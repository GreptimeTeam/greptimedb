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

use std::path::Path;
use std::sync::atomic::AtomicBool;
use std::sync::{Arc, Mutex, RwLock};
use std::time::Duration;

use client::client_manager::NodeClients;
use client::inserter::InsertOptions;
use common_base::Plugins;
use common_catalog::consts::{MIN_USER_FLOW_ID, MIN_USER_TABLE_ID};
use common_event_recorder::{DEFAULT_COMPACTION_TIME_WINDOW, EventRecorderImpl, EventRecorderRef};
use common_meta::affinity::{AffinityFallback, AffinityRef, NoopAffinity};
use common_meta::cache_invalidator::CacheInvalidatorRef;
use common_meta::cluster::Role;
use common_meta::ddl::flow_meta::FlowMetadataAllocator;
use common_meta::ddl::table_meta::{TableMetadataAllocator, TableMetadataAllocatorRef};
use common_meta::ddl::{
    DdlContext, NoopRegionFailureDetectorControl, RegionFailureDetectorControllerRef,
};
use common_meta::ddl_manager::{
    DdlManager, DdlManagerConfiguratorRef, RepartitionProcedureFactoryRef,
};
use common_meta::distributed_time_constants::{
    DistributedTimeConstants, default_distributed_time_constants,
};
use common_meta::key::flow::FlowMetadataManager;
use common_meta::key::flow::flow_state::FlowStateManager;
use common_meta::key::runtime_switch::{RuntimeSwitchManager, RuntimeSwitchManagerRef};
use common_meta::key::{TableMetadataManager, TableMetadataManagerRef};
use common_meta::kv_backend::memory::MemoryKvBackend;
use common_meta::kv_backend::{KvBackendRef, ResettableKvBackendRef};
use common_meta::node_expiry_listener::NodeExpiryListener;
use common_meta::node_manager::NodeManagerRef;
use common_meta::peer::PeerDiscoveryRef;
use common_meta::reconciliation::manager::ReconciliationManager;
use common_meta::region_keeper::{MemoryRegionKeeper, MemoryRegionKeeperRef};
use common_meta::region_registry::LeaderRegionRegistry;
use common_meta::sequence::SequenceBuilder;
use common_meta::state_store::KvStateStore;
use common_meta::stats::topic::TopicStatsRegistry;
#[cfg(feature = "kafka-wal")]
use common_meta::wal_provider::build_kafka_client;
use common_meta::wal_provider::{WalProvider, build_wal_provider};
use common_procedure::ProcedureManagerRef;
use common_procedure::local::{LocalManager, ManagerConfig};
use common_stat::ResourceStatImpl;
use common_telemetry::{info, warn};
use common_wal::config::object_store::EnableObjectStoreWal;
use snafu::{ResultExt, ensure};
use store_api::storage::MAX_REGION_SEQ;

use crate::bootstrap::build_default_meta_peer_client;
use crate::cache_invalidator::MetasrvCacheInvalidator;
use crate::cluster::MetaPeerClientRef;
use crate::discovery::node_scheduling::SchedulingAwarePeerDiscovery;
use crate::error::{self, BuildWalProviderSnafu, OtherSnafu, Result};
use crate::event::EventHandlerImpl;
use crate::gc::{DefaultGcSchedulerCtx, GcScheduler};
use crate::greptimedb_telemetry::get_greptimedb_telemetry_task;
use crate::handler::failure_handler::RegionFailureHandler;
use crate::handler::flow_state_handler::FlowStateHandler;
use crate::handler::persist_stats_handler::PersistStatsHandler;
use crate::handler::region_lease_handler::{CustomizedRegionLeaseRenewerRef, RegionLeaseHandler};
use crate::handler::{HeartbeatHandlerGroupBuilder, HeartbeatMailbox, Pushers};
use crate::metasrv::{
    ElectionRef, FLOW_ID_SEQ, METASRV_DATA_DIR, Metasrv, MetasrvInfo, MetasrvOptions,
    RegionStatAwareSelectorRef, SelectTarget, SelectorContext, SelectorFactoryRef, SelectorRef,
    TABLE_ID_SEQ,
};
use crate::node_scheduling::NodeSchedulingManager;
use crate::peer::MetasrvPeerAllocator;
use crate::procedure::drain_datanode::manager::DrainDatanodeManager;
use crate::procedure::region_migration::DefaultContextFactory;
use crate::procedure::region_migration::manager::RegionMigrationManager;
use crate::procedure::repartition::gc_requirement::RepartitionGcRequirementManager;
use crate::procedure::repartition::{
    DefaultRepartitionProcedureFactory, GcDisabledRepartitionProcedureFactory,
};
#[cfg(feature = "kafka-wal")]
use crate::procedure::wal_prune::Context as WalPruneContext;
#[cfg(feature = "kafka-wal")]
use crate::procedure::wal_prune::manager::{WalPruneManager, WalPruneTicker};
use crate::region::flush_trigger::RegionFlushTrigger;
use crate::region::supervisor::{
    DEFAULT_INITIALIZATION_RETRY_PERIOD, DEFAULT_TICK_INTERVAL, HeartbeatAcceptor,
    RegionFailureDetectorControl, RegionSupervisor, RegionSupervisorSelector,
    RegionSupervisorTicker,
};
use crate::selector::lease_based::LeaseBasedSelector;
use crate::selector::round_robin::RoundRobinSelector;
use crate::service::mailbox::MailboxRef;
use crate::service::store::cached_kv::LeaderCachedKvBackend;
use crate::state::State;
use crate::utils::database::DatabaseOperator;
use crate::utils::insert_forwarder::InsertForwarder;

/// The time window for twcs compaction of the region stats table.
const REGION_STATS_TABLE_TWCS_COMPACTION_TIME_WINDOW: Duration = Duration::from_secs(86400);

// TODO(fys): try use derive_builder macro
pub struct MetasrvBuilder {
    options: Option<MetasrvOptions>,
    kv_backend: Option<KvBackendRef>,
    in_memory: Option<ResettableKvBackendRef>,
    selector: Option<SelectorRef>,
    handler_group_builder: Option<HeartbeatHandlerGroupBuilder>,
    election: Option<ElectionRef>,
    meta_peer_client: Option<MetaPeerClientRef>,
    node_manager: Option<NodeManagerRef>,
    plugins: Option<Plugins>,
    table_metadata_allocator: Option<TableMetadataAllocatorRef>,
}

impl MetasrvBuilder {
    pub fn new() -> Self {
        Self {
            kv_backend: None,
            in_memory: None,
            selector: None,
            handler_group_builder: None,
            meta_peer_client: None,
            election: None,
            options: None,
            node_manager: None,
            plugins: None,
            table_metadata_allocator: None,
        }
    }

    pub fn options(mut self, options: MetasrvOptions) -> Self {
        self.options = Some(options);
        self
    }

    pub fn kv_backend(mut self, kv_backend: KvBackendRef) -> Self {
        self.kv_backend = Some(kv_backend);
        self
    }

    pub fn in_memory(mut self, in_memory: ResettableKvBackendRef) -> Self {
        self.in_memory = Some(in_memory);
        self
    }

    pub fn selector(mut self, selector: SelectorRef) -> Self {
        self.selector = Some(selector);
        self
    }

    pub fn heartbeat_handler(
        mut self,
        handler_group_builder: HeartbeatHandlerGroupBuilder,
    ) -> Self {
        self.handler_group_builder = Some(handler_group_builder);
        self
    }

    pub fn meta_peer_client(mut self, meta_peer_client: MetaPeerClientRef) -> Self {
        self.meta_peer_client = Some(meta_peer_client);
        self
    }

    pub fn election(mut self, election: Option<ElectionRef>) -> Self {
        self.election = election;
        self
    }

    pub fn node_manager(mut self, node_manager: NodeManagerRef) -> Self {
        self.node_manager = Some(node_manager);
        self
    }

    pub fn plugins(mut self, plugins: Plugins) -> Self {
        self.plugins = Some(plugins);
        self
    }

    pub fn table_metadata_allocator(
        mut self,
        table_metadata_allocator: TableMetadataAllocatorRef,
    ) -> Self {
        self.table_metadata_allocator = Some(table_metadata_allocator);
        self
    }

    pub fn options_ref(&self) -> Option<&MetasrvOptions> {
        self.options.as_ref()
    }

    pub fn kv_backend_ref(&self) -> Option<&KvBackendRef> {
        self.kv_backend.as_ref()
    }

    pub fn in_memory_ref(&self) -> Option<&ResettableKvBackendRef> {
        self.in_memory.as_ref()
    }

    pub fn election_ref(&self) -> Option<&ElectionRef> {
        self.election.as_ref()
    }

    pub fn meta_peer_client_ref(&self) -> Option<&MetaPeerClientRef> {
        self.meta_peer_client.as_ref()
    }

    pub fn node_manager_ref(&self) -> Option<&NodeManagerRef> {
        self.node_manager.as_ref()
    }

    pub async fn build(self) -> Result<Metasrv> {
        let MetasrvBuilder {
            election,
            meta_peer_client,
            options,
            kv_backend,
            in_memory,
            selector,
            handler_group_builder,
            node_manager,
            plugins,
            table_metadata_allocator,
        } = self;

        let options = options.unwrap_or_default();
        options.gc.validate()?;
        if options.enable_region_failover {
            // `PhiAccrualFailureDetector::from_options` truncates `min_std_deviation` to
            // whole milliseconds, so a sub-millisecond floor becomes `0.0` and `phi()`
            // panics once every recent heartbeat interval is identical.
            ensure!(
                options.failure_detector.min_std_deviation >= Duration::from_millis(1),
                error::InvalidArgumentsSnafu {
                    err_msg: "failure_detector.min_std_deviation must be at least 1ms",
                }
            );
        }
        if let Some(plugins) = &plugins
            && plugins.get::<auth::UserProviderRef>().is_some()
        {
            ensure!(
                plugins.get::<auth::PermissionCheckerRef>().is_some(),
                error::InvalidArgumentsSnafu {
                    err_msg: "A metasrv user provider requires a permission checker",
                }
            );
        } else {
            ensure!(
                options.user_provider.is_none(),
                error::InvalidArgumentsSnafu {
                    err_msg: "No metasrv user provider registered for the configured user_provider",
                }
            );
        }

        let kv_backend = kv_backend.unwrap_or_else(|| Arc::new(MemoryKvBackend::new()));
        let in_memory = in_memory.unwrap_or_else(|| Arc::new(MemoryKvBackend::new()));

        let state = Arc::new(RwLock::new(match election {
            None => State::leader(options.grpc.server_addr.clone(), true),
            Some(_) => State::follower(options.grpc.server_addr.clone()),
        }));

        let leader_cached_kv_backend = Arc::new(LeaderCachedKvBackend::new(
            state.clone(),
            kv_backend.clone(),
        ));

        let meta_peer_client = meta_peer_client
            .unwrap_or_else(|| build_default_meta_peer_client(&election, &in_memory));

        let node_scheduling_manager = Arc::new(NodeSchedulingManager::new(kv_backend.clone()));

        // The only place a node scheduling decorator is built. Every consumer that reads the
        // datanode list (region placement, failover exclusions) must go through
        // `Metasrv::selector_ctx().peer_discovery`, and building a `PeerDiscoveryRef` from the raw
        // client is impossible by construction. Bypassing this decorator silently drops the
        // drain fence, so do not build a second instance.
        let selector_ctx = SelectorContext {
            affinity_fallback: plugins
                .as_ref()
                .and_then(|plugins| plugins.get::<AffinityFallback>())
                .unwrap_or_default(),
            affinity: plugins
                .as_ref()
                .and_then(|plugins| plugins.get::<AffinityRef>())
                .unwrap_or_else(|| Arc::new(NoopAffinity)),
            peer_discovery: Arc::new(SchedulingAwarePeerDiscovery::new(
                node_scheduling_manager.clone(),
                meta_peer_client.clone(),
            )),
        };
        // Frontends only; the decorator passes them through unchanged.
        let database_operator =
            Arc::new(DatabaseOperator::new(selector_ctx.peer_discovery.clone()));

        let event_inserter = Box::new(InsertForwarder::new(
            database_operator.clone(),
            Some(InsertOptions {
                ttl: options.event_recorder.ttl,
                append_mode: true,
                twcs_compaction_time_window: Some(DEFAULT_COMPACTION_TIME_WINDOW),
            }),
        ));
        // Builds the event recorder to record important events and persist them as the system table.
        let event_recorder = Arc::new(EventRecorderImpl::with_event_type_filter(
            Box::new(EventHandlerImpl::new(event_inserter)),
            options.event_recorder.event_types.clone(),
            options.event_recorder.flush_interval,
        ));

        let selector = selector.unwrap_or_else(|| Arc::new(LeaseBasedSelector));
        let pushers = Pushers::default();
        let mailbox = build_mailbox(&kv_backend, &pushers);
        let runtime_switch_manager = Arc::new(RuntimeSwitchManager::new(kv_backend.clone()));
        let repartition_gc_requirement_manager =
            Arc::new(RepartitionGcRequirementManager::new(kv_backend.clone()));
        let procedure_manager = build_procedure_manager(
            &options,
            &kv_backend,
            &runtime_switch_manager,
            event_recorder,
        );

        let table_metadata_manager = Arc::new(TableMetadataManager::new(
            leader_cached_kv_backend.clone() as _,
        ));
        let flow_metadata_manager = Arc::new(FlowMetadataManager::new(
            leader_cached_kv_backend.clone() as _,
        ));

        let wal_provider = build_wal_provider(&options.wal, kv_backend.clone())
            .await
            .context(BuildWalProviderSnafu)?;
        if matches!(wal_provider, WalProvider::ObjectStore { .. }) {
            ensure!(
                plugins
                    .as_ref()
                    .and_then(|plugins| plugins.get::<EnableObjectStoreWal>())
                    .is_some(),
                error::InvalidArgumentsSnafu {
                    err_msg: "WAL provider `experimental_object_store` requires the `EnableObjectStoreWal` plugin",
                }
            );
        }

        let wal_provider = Arc::new(wal_provider);
        let is_remote_wal = wal_provider.is_remote_wal();
        let table_metadata_allocator = table_metadata_allocator.unwrap_or_else(|| {
            let sequence = Arc::new(
                SequenceBuilder::new(TABLE_ID_SEQ, kv_backend.clone())
                    .initial(MIN_USER_TABLE_ID as u64)
                    .step(10)
                    .build(),
            );
            let peer_allocator = Arc::new(
                MetasrvPeerAllocator::new(selector_ctx.clone(), selector.clone())
                    .with_max_items(MAX_REGION_SEQ),
            );
            Arc::new(TableMetadataAllocator::with_peer_allocator(
                sequence,
                wal_provider.clone(),
                peer_allocator,
            ))
        });
        let table_id_allocator = table_metadata_allocator.table_id_allocator();

        let flow_selector =
            Arc::new(RoundRobinSelector::new(SelectTarget::Flownode)) as SelectorRef;

        let flow_metadata_allocator = {
            // for now flownode just use round-robin selector
            let flow_selector_ctx = selector_ctx.clone();
            let peer_allocator = Arc::new(MetasrvPeerAllocator::new(
                flow_selector_ctx,
                flow_selector.clone(),
            ));
            let seq = Arc::new(
                SequenceBuilder::new(FLOW_ID_SEQ, kv_backend.clone())
                    .initial(MIN_USER_FLOW_ID as u64)
                    .step(10)
                    .build(),
            );

            Arc::new(FlowMetadataAllocator::with_peer_allocator(
                seq,
                peer_allocator,
            ))
        };
        let flow_state_handler =
            FlowStateHandler::new(FlowStateManager::new(in_memory.clone().as_kv_backend_ref()));

        let memory_region_keeper = Arc::new(MemoryRegionKeeper::default());
        let node_manager = node_manager.unwrap_or_else(|| {
            let datanode_client_channel_config = options.datanode.client.channel_config();
            Arc::new(NodeClients::new(datanode_client_channel_config))
        });
        let cache_invalidator = Arc::new(MetasrvCacheInvalidator::new(
            mailbox.clone(),
            MetasrvInfo {
                server_addr: options.grpc.server_addr.clone(),
            },
        ));

        if !is_remote_wal && options.enable_region_failover {
            ensure!(
                options.allow_region_failover_on_local_wal,
                error::UnexpectedSnafu {
                    violated: "Region failover is not supported in the local WAL implementation!
                    If you want to enable region failover for local WAL, please set `allow_region_failover_on_local_wal` to true.",
                }
            );
            if options.allow_region_failover_on_local_wal {
                warn!(
                    "Region failover is force enabled in the local WAL implementation! This may lead to data loss during failover!"
                );
            }
        }

        let (tx, rx) = RegionSupervisor::channel();
        let (region_failure_detector_controller, region_supervisor_ticker): (
            RegionFailureDetectorControllerRef,
            Option<std::sync::Arc<RegionSupervisorTicker>>,
        ) = if options.enable_region_failover {
            (
                Arc::new(RegionFailureDetectorControl::new(tx.clone())) as _,
                Some(Arc::new(RegionSupervisorTicker::new(
                    DEFAULT_TICK_INTERVAL,
                    options.region_failure_detector_initialization_delay,
                    DEFAULT_INITIALIZATION_RETRY_PERIOD,
                    tx.clone(),
                ))),
            )
        } else {
            (Arc::new(NoopRegionFailureDetectorControl) as _, None as _)
        };

        let region_migration_manager = RegionMigrationManager::new(
            procedure_manager.clone(),
            DefaultContextFactory::new(
                in_memory.clone(),
                table_metadata_manager.clone(),
                memory_region_keeper.clone(),
                region_failure_detector_controller.clone(),
                mailbox.clone(),
                options.grpc.server_addr.clone(),
                cache_invalidator.clone(),
            ),
        );
        let region_migration_manager = if let Some(configurator) = plugins
            .as_ref()
            .and_then(|plugins| plugins.get::<RegionMigrationManagerConfiguratorRef>())
        {
            configurator.configure(
                region_migration_manager,
                RegionMigrationManagerConfigureContext {
                    procedure_manager: procedure_manager.clone(),
                    table_metadata_manager: table_metadata_manager.clone(),
                    memory_region_keeper: memory_region_keeper.clone(),
                    mailbox: mailbox.clone(),
                    server_addr: options.grpc.server_addr.clone(),
                    cache_invalidator: cache_invalidator.clone(),
                    meta_peer_client: meta_peer_client.clone(),
                },
            )?
        } else {
            region_migration_manager
        };
        let region_migration_manager = Arc::new(region_migration_manager);
        region_migration_manager.try_start()?;

        let affinity_resolver = plugins
            .as_ref()
            .and_then(|plugins| plugins.get::<SelectorFactoryRef>())
            .and_then(|factory| {
                factory.build_affinity_resolver(
                    meta_peer_client.clone(),
                    selector_ctx.peer_discovery.clone(),
                )
            });
        let drain_datanode_manager = Arc::new(DrainDatanodeManager::new(
            procedure_manager.clone(),
            table_metadata_manager.clone(),
            node_scheduling_manager.clone(),
            region_migration_manager.clone(),
            selector_ctx.clone(),
            selector.clone(),
            affinity_resolver.clone(),
        ));
        drain_datanode_manager.try_start()?;
        let region_supervisor_selector = plugins
            .as_ref()
            .and_then(|plugins| plugins.get::<RegionStatAwareSelectorRef>());

        let supervisor_selector = match region_supervisor_selector {
            Some(selector) => {
                info!("Using region stat aware selector");
                RegionSupervisorSelector::RegionStatAwareSelector(selector)
            }
            None => RegionSupervisorSelector::NaiveSelector(selector.clone()),
        };

        let region_failover_handler = if options.enable_region_failover {
            let region_supervisor = RegionSupervisor::new(
                rx,
                options.failure_detector,
                selector_ctx.clone(),
                supervisor_selector,
                region_migration_manager.clone(),
                runtime_switch_manager.clone(),
                meta_peer_client.clone(),
                leader_cached_kv_backend.clone(),
            )
            .with_state(state.clone());
            let region_supervisor = if let Some(resolver) = &affinity_resolver {
                region_supervisor.with_affinity_resolver(resolver.clone())
            } else {
                region_supervisor
            };

            Some(RegionFailureHandler::new(
                region_supervisor,
                HeartbeatAcceptor::new(tx),
            ))
        } else {
            None
        };

        let leader_region_registry = Arc::new(LeaderRegionRegistry::default());
        let topic_stats_registry = Arc::new(TopicStatsRegistry::default());

        let ddl_context = DdlContext {
            peer_alloc_context_provider: None,
            affinity_fallback: selector_ctx.affinity_fallback,
            affinity_resolver,
            node_manager: node_manager.clone(),
            cache_invalidator: cache_invalidator.clone(),
            memory_region_keeper: memory_region_keeper.clone(),
            leader_region_registry: leader_region_registry.clone(),
            table_metadata_manager: table_metadata_manager.clone(),
            table_metadata_allocator: table_metadata_allocator.clone(),
            flow_metadata_manager: flow_metadata_manager.clone(),
            flow_metadata_allocator: flow_metadata_allocator.clone(),
            region_failure_detector_controller,
            soft_drop_enabled: ddl_soft_drop_enabled(&options),
            soft_drop_retention: ddl_soft_drop_retention(&options),
            create_database_metadata_committer: None,
        };
        let procedure_manager_c = procedure_manager.clone();
        let repartition_procedure_factory: RepartitionProcedureFactoryRef = if options.gc.enable {
            Arc::new(DefaultRepartitionProcedureFactory::new(
                mailbox.clone(),
                options.grpc.server_addr.clone(),
                repartition_gc_requirement_manager.clone(),
            ))
        } else {
            Arc::new(GcDisabledRepartitionProcedureFactory::new(
                mailbox.clone(),
                options.grpc.server_addr.clone(),
                repartition_gc_requirement_manager.clone(),
            ))
        };
        let ddl_manager = DdlManager::new(
            ddl_context,
            procedure_manager_c,
            repartition_procedure_factory,
        );

        let ddl_manager = if let Some(configurator) = plugins
            .as_ref()
            .and_then(|p| p.get::<DdlManagerConfiguratorRef<DdlManagerConfigureContext>>())
        {
            let ctx = DdlManagerConfigureContext {
                kv_backend: kv_backend.clone(),
                peer_discovery: selector_ctx.peer_discovery.clone(),
            };
            configurator
                .configure(ddl_manager, ctx)
                .await
                .context(OtherSnafu)?
        } else {
            ddl_manager
        };
        ddl_manager
            .register_loaders()
            .context(error::InitDdlManagerSnafu)?;

        let ddl_manager = Arc::new(ddl_manager);

        let region_flush_ticker = if let Some(remote_wal_options) = options.wal.remote_wal_options()
        {
            let (region_flush_trigger, region_flush_ticker) = RegionFlushTrigger::new(
                table_metadata_manager.clone(),
                leader_region_registry.clone(),
                topic_stats_registry.clone(),
                mailbox.clone(),
                options.grpc.server_addr.clone(),
                remote_wal_options.flush_trigger_size,
                remote_wal_options.checkpoint_trigger_size,
                remote_wal_options.region_flush_trigger_interval,
                remote_wal_options.periodic_checkpoint_persist_interval,
            );
            region_flush_trigger.try_start()?;

            Some(Arc::new(region_flush_ticker))
        } else {
            None
        };

        // Kafka WAL prune ticker and manager.
        #[cfg(feature = "kafka-wal")]
        let wal_prune_ticker = if let Some(remote_wal_options) = options.wal.remote_wal_options()
            && options.wal.enable_active_wal_pruning()
        {
            let (tx, rx) = WalPruneManager::channel();
            let kafka_client = build_kafka_client(&remote_wal_options.connection)
                .await
                .context(error::BuildKafkaClientSnafu)?;
            let wal_prune_context = WalPruneContext {
                client: Arc::new(kafka_client),
                table_metadata_manager: table_metadata_manager.clone(),
                leader_region_registry: leader_region_registry.clone(),
            };
            let wal_prune_manager = WalPruneManager::new(
                remote_wal_options.auto_prune_parallelism,
                remote_wal_options.auto_prune_logical_delete,
                rx,
                procedure_manager.clone(),
                wal_prune_context,
            );
            // Start manager in background. Ticker will be started in the main thread to send ticks.
            wal_prune_manager.try_start().await?;
            let wal_prune_ticker = Arc::new(WalPruneTicker::new(
                remote_wal_options.auto_prune_interval,
                tx.clone(),
            ));
            Some(wal_prune_ticker)
        } else {
            None
        };

        let gc_ticker = if options.gc.enable {
            let gc_scheduler_ctx = DefaultGcSchedulerCtx::try_new(
                table_metadata_manager.clone(),
                procedure_manager.clone(),
                runtime_switch_manager.clone(),
                #[cfg(feature = "enterprise")]
                ddl_manager.clone(),
                meta_peer_client.clone(),
                mailbox.clone(),
                options.grpc.server_addr.clone(),
            )?;
            let (gc_scheduler, gc_ticker) = GcScheduler::new_with_config(
                gc_scheduler_ctx,
                runtime_switch_manager.clone(),
                options.gc.clone(),
            )?;
            gc_scheduler.try_start()?;

            Some(Arc::new(gc_ticker))
        } else {
            None
        };

        let customized_region_lease_renewer = plugins
            .as_ref()
            .and_then(|plugins| plugins.get::<CustomizedRegionLeaseRenewerRef>());

        let persist_region_stats_handler = if !options.stats_persistence.ttl.is_zero() {
            let inserter = Box::new(InsertForwarder::new(
                database_operator.clone(),
                Some(InsertOptions {
                    ttl: options.stats_persistence.ttl,
                    append_mode: true,
                    twcs_compaction_time_window: Some(
                        REGION_STATS_TABLE_TWCS_COMPACTION_TIME_WINDOW,
                    ),
                }),
            ));

            Some(PersistStatsHandler::new(
                inserter,
                options.stats_persistence.interval,
            ))
        } else {
            None
        };

        let handler_group_builder = match handler_group_builder {
            Some(handler_group_builder) => handler_group_builder,
            None => {
                let region_lease_handler = RegionLeaseHandler::new(
                    default_distributed_time_constants().region_lease.as_secs(),
                    table_metadata_manager.clone(),
                    memory_region_keeper.clone(),
                    customized_region_lease_renewer,
                );

                HeartbeatHandlerGroupBuilder::new(pushers)
                    .with_plugins(plugins.clone())
                    .with_region_failure_handler(region_failover_handler)
                    .with_region_lease_handler(Some(region_lease_handler))
                    .with_flush_stats_factor(Some(options.flush_stats_factor))
                    .with_flow_state_handler(Some(flow_state_handler))
                    .with_persist_stats_handler(persist_region_stats_handler)
                    .add_default_handlers()
            }
        };

        let enable_telemetry = options.enable_telemetry;
        let metasrv_home = Path::new(&options.data_home)
            .join(METASRV_DATA_DIR)
            .to_string_lossy()
            .to_string();

        let reconciliation_manager = Arc::new(ReconciliationManager::new(
            node_manager.clone(),
            table_metadata_manager.clone(),
            cache_invalidator.clone(),
            procedure_manager.clone(),
        ));
        reconciliation_manager
            .try_start()
            .context(error::InitReconciliationManagerSnafu)?;

        let mut resource_stat = ResourceStatImpl::default();
        resource_stat.start_collect_cpu_usage();

        let datanode_lease =
            DistributedTimeConstants::from_heartbeat_interval(options.heartbeat_interval)
                .datanode_lease;
        let node_expiry_listener = Arc::new(
            NodeExpiryListener::new(options.node_max_idle_time, in_memory.clone())
                .with_role_idle_limit(Role::Datanode, datanode_lease.saturating_mul(5)),
        );

        Ok(Metasrv {
            node_expiry_listener,
            state,
            started: Arc::new(AtomicBool::new(false)),
            start_time_ms: common_time::util::current_time_millis() as u64,
            options,
            in_memory,
            kv_backend,
            leader_cached_kv_backend,
            meta_peer_client: meta_peer_client.clone(),
            selector,
            selector_ctx,
            // TODO(jeremy): We do not allow configuring the flow selector.
            flow_selector,
            handler_group: RwLock::new(None),
            handler_group_builder: Mutex::new(Some(handler_group_builder)),
            leadership_change_notifier: Mutex::new(None),
            election,
            procedure_manager,
            mailbox,
            ddl_manager,
            wal_provider,
            table_metadata_manager,
            runtime_switch_manager,
            repartition_gc_requirement_manager,
            greptimedb_telemetry_task: get_greptimedb_telemetry_task(
                Some(metasrv_home),
                meta_peer_client,
                enable_telemetry,
            )
            .await,
            plugins: plugins.unwrap_or_default(),
            memory_region_keeper,
            region_migration_manager,
            drain_datanode_manager,
            region_supervisor_ticker,
            cache_invalidator,
            leader_region_registry,
            #[cfg(feature = "kafka-wal")]
            wal_prune_ticker,
            region_flush_ticker,
            table_id_allocator,
            reconciliation_manager,
            topic_stats_registry,
            resource_stat: Arc::new(resource_stat),
            gc_ticker,
            database_operator,
            node_scheduling_manager,
        })
    }
}

fn build_mailbox(kv_backend: &KvBackendRef, pushers: &Pushers) -> MailboxRef {
    let mailbox_sequence = SequenceBuilder::new("heartbeat_mailbox", kv_backend.clone())
        .initial(1)
        .step(100)
        .build();

    HeartbeatMailbox::create(pushers.clone(), mailbox_sequence)
}

fn build_procedure_manager(
    options: &MetasrvOptions,
    kv_backend: &KvBackendRef,
    runtime_switch_manager: &RuntimeSwitchManagerRef,
    event_recorder: EventRecorderRef,
) -> ProcedureManagerRef {
    let manager_config = ManagerConfig {
        max_retry_times: options.procedure.max_retry_times,
        retry_delay: options.procedure.retry_delay,
        max_running_procedures: options.procedure.max_running_procedures,
        ..Default::default()
    };
    let kv_state_store = Arc::new(
        KvStateStore::new(kv_backend.clone()).with_max_value_size(
            options
                .procedure
                .max_metadata_value_size
                .map(|v| v.as_bytes() as usize),
        ),
    );

    Arc::new(LocalManager::new(
        manager_config,
        kv_state_store.clone(),
        kv_state_store,
        Some(runtime_switch_manager.clone()),
        Some(event_recorder),
    ))
}

/// Resolves if soft-drop is enabled from metasrv options.
///
/// Soft drop is an enterprise-only feature; it is always disabled in
/// non-enterprise builds regardless of the configuration.
fn ddl_soft_drop_enabled(options: &MetasrvOptions) -> bool {
    cfg!(feature = "enterprise") && options.gc.experimental_soft_drop.enable
}

/// Returns soft-drop retention for recovering persisted procedures.
fn ddl_soft_drop_retention(options: &MetasrvOptions) -> Option<Duration> {
    Some(options.gc.experimental_soft_drop.retention)
}

impl Default for MetasrvBuilder {
    fn default() -> Self {
        Self::new()
    }
}

/// Configures migration extensions before their procedure loaders are started.
pub trait RegionMigrationManagerConfigurator: Send + Sync {
    /// Installs migration factories and their recovery loaders before startup.
    fn configure(
        &self,
        manager: RegionMigrationManager,
        context: RegionMigrationManagerConfigureContext,
    ) -> Result<RegionMigrationManager>;
}

pub type RegionMigrationManagerConfiguratorRef = Arc<dyn RegionMigrationManagerConfigurator>;

/// Shared runtime dependencies available while assembling migration extensions.
pub struct RegionMigrationManagerConfigureContext {
    pub procedure_manager: ProcedureManagerRef,
    pub table_metadata_manager: TableMetadataManagerRef,
    pub memory_region_keeper: MemoryRegionKeeperRef,
    pub mailbox: MailboxRef,
    pub server_addr: String,
    pub cache_invalidator: CacheInvalidatorRef,
    pub meta_peer_client: MetaPeerClientRef,
}

/// The context for [`DdlManagerConfiguratorRef`].
pub struct DdlManagerConfigureContext {
    pub kv_backend: KvBackendRef,
    pub peer_discovery: PeerDiscoveryRef,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn test_configured_user_provider_requires_registered_provider() {
        let options = MetasrvOptions {
            user_provider: Some("static_user_provider:cmd:user=secret".to_string().into()),
            ..Default::default()
        };
        for builder in [
            MetasrvBuilder::new(),
            MetasrvBuilder::new().plugins(Plugins::new()),
        ] {
            let result = builder.options(options.clone()).build().await;
            assert!(matches!(
                result,
                Err(error::Error::InvalidArguments { err_msg, .. })
                    if err_msg == "No metasrv user provider registered for the configured user_provider"
            ));
        }
    }

    #[tokio::test]
    async fn test_user_provider_requires_permission_checker() {
        let plugins = Plugins::new();
        plugins.insert::<auth::UserProviderRef>(
            auth::user_provider_from_option("static_user_provider:cmd:user=secret").unwrap(),
        );
        let result = MetasrvBuilder::new().plugins(plugins).build().await;
        assert!(matches!(
            result,
            Err(error::Error::InvalidArguments { err_msg, .. })
                if err_msg == "A metasrv user provider requires a permission checker"
        ));
    }

    #[tokio::test]
    async fn test_migration_factory_is_resolved_during_construction() {
        use crate::procedure::region_migration::test_util::TestRegionFollowerMigrationProcedureFactory;
        struct Configurator;
        impl RegionMigrationManagerConfigurator for Configurator {
            fn configure(
                &self,
                manager: RegionMigrationManager,
                _context: RegionMigrationManagerConfigureContext,
            ) -> Result<RegionMigrationManager> {
                let factory = Arc::new(TestRegionFollowerMigrationProcedureFactory::default());
                Ok(manager.with_follower_migration_factory(factory))
            }
        }
        for installed in [false, true] {
            let plugins = Plugins::default();
            if installed {
                plugins.insert::<RegionMigrationManagerConfiguratorRef>(Arc::new(Configurator));
            }
            let metasrv = MetasrvBuilder::new()
                .plugins(plugins.clone())
                .build()
                .await
                .unwrap();
            assert_eq!(
                installed,
                metasrv
                    .region_migration_manager()
                    .supports_follower_migration()
            );
            // Runtime registry changes do not alter an assembled manager's dependencies.
            if !installed {
                plugins.insert::<RegionMigrationManagerConfiguratorRef>(Arc::new(Configurator));
            }
            assert_eq!(
                installed,
                metasrv
                    .region_migration_manager()
                    .supports_follower_migration()
            );
        }
    }

    #[cfg(all(feature = "enterprise", feature = "object-store-wal"))]
    #[tokio::test]
    async fn test_object_store_wal_requires_enablement() {
        use common_wal::config::MetasrvWalConfig;

        let options = MetasrvOptions {
            wal: MetasrvWalConfig::ObjectStore(Default::default()),
            enable_region_failover: true,
            enable_telemetry: false,
            ..Default::default()
        };
        let result = MetasrvBuilder::new().options(options.clone()).build().await;
        assert!(matches!(
            result,
            Err(error::Error::InvalidArguments { err_msg, .. })
                if err_msg == "WAL provider `experimental_object_store` requires the `EnableObjectStoreWal` plugin"
        ));
        let plugins = Plugins::new();
        plugins.insert(EnableObjectStoreWal);
        let metasrv = MetasrvBuilder::new()
            .options(options)
            .plugins(plugins)
            .build()
            .await
            .unwrap();
        assert!(metasrv.wal_provider.is_remote_wal());
        assert!(metasrv.region_supervisor_ticker.is_some());
        assert!(metasrv.region_flush_ticker.is_none());
        #[cfg(feature = "kafka-wal")]
        assert!(metasrv.wal_prune_ticker.is_none());
    }

    #[cfg(feature = "enterprise")]
    #[test]
    fn test_ddl_soft_drop_gate_preserves_retention_for_recovery() {
        let mut options = MetasrvOptions::default();
        options.gc.enable = true;
        options.gc.experimental_soft_drop.enable = true;
        options.gc.experimental_soft_drop.retention = Duration::from_secs(123);

        assert!(ddl_soft_drop_enabled(&options));
        assert_eq!(
            Some(Duration::from_secs(123)),
            ddl_soft_drop_retention(&options)
        );
    }

    #[cfg(not(feature = "enterprise"))]
    #[test]
    fn test_ddl_soft_drop_is_always_disabled_in_non_enterprise_build() {
        let mut options = MetasrvOptions::default();
        options.gc.enable = true;
        options.gc.experimental_soft_drop.enable = true;
        options.gc.experimental_soft_drop.retention = Duration::from_secs(123);

        assert!(!ddl_soft_drop_enabled(&options));
        // Retention is preserved for recovering persisted procedures.
        assert_eq!(
            Some(Duration::from_secs(123)),
            ddl_soft_drop_retention(&options)
        );
    }

    #[test]
    fn test_ddl_soft_drop_is_disabled_by_default() {
        assert!(!ddl_soft_drop_enabled(&MetasrvOptions::default()));
    }

    #[test]
    fn test_soft_drop_options_are_validated() {
        let mut options = MetasrvOptions::default();
        options.gc.enable = true;
        options.gc.experimental_soft_drop.enable = true;
        options.gc.experimental_soft_drop.retention = Duration::ZERO;

        assert!(options.gc.validate().is_err());
    }

    #[tokio::test]
    async fn test_builder_rejects_soft_drop_when_gc_is_disabled() {
        let mut options = MetasrvOptions::default();
        options.gc.experimental_soft_drop.enable = true;

        assert!(
            MetasrvBuilder::new()
                .options(options)
                .build()
                .await
                .is_err()
        );
    }

    #[tokio::test]
    async fn test_builder_rejects_sub_millisecond_min_std_deviation() {
        for min_std_deviation in ["0s", "500us"] {
            let options: MetasrvOptions = toml::from_str(&format!(
                "enable_region_failover = true\nallow_region_failover_on_local_wal = true\n[failure_detector]\nmin_std_deviation = \"{min_std_deviation}\"\n"
            ))
            .unwrap();

            let err = MetasrvBuilder::new()
                .options(options)
                .build()
                .await
                .err()
                .unwrap();
            assert!(matches!(err, error::Error::InvalidArguments { .. }));
            assert!(err.to_string().contains("min_std_deviation"));
        }

        let options: MetasrvOptions = toml::from_str(
            "enable_region_failover = true\nallow_region_failover_on_local_wal = true\n[failure_detector]\nmin_std_deviation = \"1ms\"\n",
        )
        .unwrap();
        MetasrvBuilder::new()
            .options(options)
            .build()
            .await
            .unwrap();

        let options: MetasrvOptions = toml::from_str(
            "enable_region_failover = false\nallow_region_failover_on_local_wal = true\n[failure_detector]\nmin_std_deviation = \"0s\"\n",
        )
        .unwrap();
        MetasrvBuilder::new()
            .options(options)
            .build()
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn test_builder_skips_gc_validation_when_gc_is_disabled() {
        let mut options = MetasrvOptions::default();
        options.gc.enable = false;
        options.gc.max_concurrent_tables = 0;

        let metasrv = MetasrvBuilder::new()
            .options(options)
            .build()
            .await
            .unwrap();
        let context = metasrv.ddl_manager().create_context();
        assert_eq!(context.affinity_fallback, AffinityFallback::Error);
        assert!(context.affinity_resolver.is_none());
        assert!(context.peer_alloc_context_provider.is_none());
    }

    #[tokio::test]
    async fn test_builder_injects_affinity_components() {
        use std::sync::atomic::{AtomicUsize, Ordering};

        use common_meta::affinity::{
            Affinity, AffinityRef, AffinityReference, AffinityRequirements, AffinityResolver,
            AffinityResolverRef,
        };
        use common_meta::cluster::NodeInfo;
        use common_meta::error::Result as MetaResult;

        use common_meta::ddl_manager::DdlManagerConfigurator;

        use crate::discovery::node_info::NodeInfoAccessor;
        use crate::metasrv::{SelectorFactory, SelectorFactoryContext};

        struct TestAffinity;

        impl Affinity for TestAffinity {
            fn matches(&self, _: &AffinityRequirements, _: &NodeInfo) -> bool {
                true
            }
        }

        struct TestResolver;

        #[async_trait::async_trait]
        impl AffinityResolver for TestResolver {
            async fn resolve(
                &self,
                references: &[AffinityReference],
            ) -> MetaResult<Vec<Option<AffinityRequirements>>> {
                Ok(vec![None; references.len()])
            }
        }

        struct RecordingFactory {
            calls: Arc<AtomicUsize>,
            resolver: AffinityResolverRef,
            discovery: Arc<std::sync::Mutex<Option<PeerDiscoveryRef>>>,
        }

        struct RecordingConfigurator {
            discovery: Arc<std::sync::Mutex<Option<PeerDiscoveryRef>>>,
        }

        #[async_trait::async_trait]
        impl DdlManagerConfigurator<DdlManagerConfigureContext> for RecordingConfigurator {
            async fn configure(
                &self,
                ddl_manager: DdlManager,
                ctx: DdlManagerConfigureContext,
            ) -> std::result::Result<DdlManager, common_error::ext::BoxedError> {
                *self.discovery.lock().unwrap() = Some(ctx.peer_discovery);
                Ok(ddl_manager)
            }
        }

        impl SelectorFactory for RecordingFactory {
            fn build_affinity_resolver(
                &self,
                _: Arc<dyn NodeInfoAccessor>,
                peer_discovery: PeerDiscoveryRef,
            ) -> Option<AffinityResolverRef> {
                *self.discovery.lock().unwrap() = Some(peer_discovery);
                self.calls.fetch_add(1, Ordering::Relaxed);
                Some(self.resolver.clone())
            }

            fn build(&self, ctx: SelectorFactoryContext) -> SelectorRef {
                ctx.base_selector
            }
        }

        let factory_discovery = Arc::new(std::sync::Mutex::new(None));
        let configurator_discovery = Arc::new(std::sync::Mutex::new(None));
        let calls = Arc::new(AtomicUsize::new(0));
        let resolver: AffinityResolverRef = Arc::new(TestResolver);
        let affinity: AffinityRef = Arc::new(TestAffinity);
        let plugins = Plugins::new();
        plugins.insert(affinity.clone());
        plugins.insert(AffinityFallback::Unconstrained);
        plugins.insert(Arc::new(RecordingFactory {
            calls: calls.clone(),
            resolver: resolver.clone(),
            discovery: factory_discovery.clone(),
        }) as SelectorFactoryRef);
        plugins.insert(Arc::new(RecordingConfigurator {
            discovery: configurator_discovery.clone(),
        })
            as DdlManagerConfiguratorRef<DdlManagerConfigureContext>);
        let metasrv = MetasrvBuilder::new()
            .options(MetasrvOptions {
                enable_telemetry: false,
                ..Default::default()
            })
            .plugins(plugins)
            .build()
            .await
            .unwrap();

        assert_eq!(
            metasrv.selector_ctx().affinity_fallback,
            AffinityFallback::Unconstrained
        );
        assert_eq!(
            metasrv.ddl_manager().create_context().affinity_fallback,
            AffinityFallback::Unconstrained
        );
        assert_eq!(calls.load(Ordering::Relaxed), 1);
        for discovery in [factory_discovery, configurator_discovery] {
            assert!(Arc::ptr_eq(
                discovery.lock().unwrap().as_ref().unwrap(),
                &metasrv.selector_ctx().peer_discovery,
            ));
        }
        assert!(Arc::ptr_eq(&metasrv.selector_ctx().affinity, &affinity));
        assert!(Arc::ptr_eq(
            metasrv
                .ddl_manager()
                .create_context()
                .affinity_resolver
                .as_ref()
                .unwrap(),
            &resolver
        ));
    }

    #[tokio::test]
    async fn test_datanode_expiry_without_election() {
        use common_meta::cluster::{NodeInfo, NodeInfoKey};
        use common_meta::peer::Peer;
        use common_meta::rpc::store::PutRequest;

        // Seed two registrations on opposite sides of the expected cleanup threshold.
        for (heartbeat_secs, global_secs, retained_age, expired_age) in [
            (90, 86_400, 70, 1_360),
            (3, 86_400, 40, 55),
            (90, 86_400, 1_350, 1_360),
            (90, 30, 20, 35),
        ] {
            let metasrv = MetasrvBuilder::new()
                .options(MetasrvOptions {
                    heartbeat_interval: Duration::from_secs(heartbeat_secs),
                    node_max_idle_time: Duration::from_secs(global_secs),
                    ..Default::default()
                })
                .build()
                .await
                .unwrap();
            assert!(metasrv.election().is_none());
            crate::test_util::put_datanodes(
                metasrv.meta_peer_client(),
                vec![Peer::empty(1), Peer::empty(2)],
            )
            .await;
            let backend = metasrv.in_memory();
            let key = |node_id| {
                Vec::from(&NodeInfoKey {
                    role: Role::Datanode,
                    node_id,
                })
            };
            for (id, age) in [(1, retained_age), (2, expired_age)] {
                let record = backend.get(&key(id)).await.unwrap().unwrap();
                let mut node = NodeInfo::try_from(record.value).unwrap();
                node.last_activity_ts -= age * 1000;
                backend
                    .put(
                        PutRequest::new()
                            .with_key(key(id))
                            .with_value(Vec::try_from(node).unwrap()),
                    )
                    .await
                    .unwrap();
            }

            metasrv.try_start().await.unwrap();
            tokio::time::timeout(Duration::from_secs(5), async {
                while backend.get(&key(2)).await.unwrap().is_some() {
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
            })
            .await
            .expect("expired datanode should be removed on the first cleanup tick");
            assert!(
                backend.get(&key(1)).await.unwrap().is_some(),
                "heartbeat={heartbeat_secs}s, age={retained_age}s"
            );
            metasrv.shutdown().await.unwrap();
        }
    }

    #[tokio::test]
    async fn test_builder_wires_node_scheduling_discovery() {
        use common_meta::peer::Peer;

        use crate::key::NodeSchedulingRole;
        use crate::test_util::put_datanodes;

        let metasrv = MetasrvBuilder::new()
            .options(MetasrvOptions {
                enable_telemetry: false,
                ..Default::default()
            })
            .build()
            .await
            .unwrap();

        put_datanodes(
            metasrv.meta_peer_client(),
            vec![Peer::empty(1), Peer::empty(2)],
        )
        .await;
        metasrv
            .node_scheduling_manager()
            .mark_unschedulable(NodeSchedulingRole::Datanode, 2)
            .await
            .unwrap();

        let datanodes = metasrv
            .selector_ctx()
            .peer_discovery
            .active_datanodes(None)
            .await
            .unwrap();
        assert_eq!(2, datanodes.len());
        for datanode in datanodes {
            let expected = datanode.peer.id != 2;
            assert_eq!(Some(expected), datanode.schedulable);
        }
    }
}
