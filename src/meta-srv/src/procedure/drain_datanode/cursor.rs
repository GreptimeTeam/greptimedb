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

use std::any::Any;

use common_meta::rpc::router::RegionRoute;
use common_procedure::{Context as ProcedureContext, Status};
use common_telemetry::info;
use serde::{Deserialize, Serialize};
use store_api::storage::RegionId;

use crate::error::{self, Result};
use crate::procedure::drain_datanode::dispatch::Dispatch;
use crate::procedure::drain_datanode::drain_datanode_end::DrainDatanodeEnd;
use crate::procedure::drain_datanode::{Context, MAX_RESCAN_ROUNDS, State, utils};
use crate::procedure::region_migration::utils::RegionMigrationTaskBatch;

/// Buffers a multiple of the round budget to gather same-topic regions while bounding memory.
const SCAN_BUFFER_FACTOR: usize = 4;

/// Scans region groups, prepares migrations, and confirms completion with a fresh scan.
#[derive(Debug, Default, Clone, Serialize, Deserialize)]
pub(crate) struct DrainDatanodeCursor {
    /// The group being prepared, retained when preparation needs a retry.
    #[serde(skip)]
    region_group: Vec<RegionId>,
    /// Batches prepared for this round, retained when a later scan or preparation fails.
    #[serde(skip)]
    batches: Vec<RegionMigrationTaskBatch>,
}

impl DrainDatanodeCursor {
    /// Starts a fresh scan of the authoritative table routes.
    ///
    /// Scans are bounded by [`MAX_RESCAN_ROUNDS`]: a datanode whose regions keep
    /// coming back must not be rescanned forever.
    fn start_scan(&mut self, ctx: &mut Context) -> Result<()> {
        let node_id = ctx.persistent_ctx.node_id;
        if ctx.volatile_ctx.rescan_round >= MAX_RESCAN_ROUNDS {
            return error::DrainDatanodeRescanExceededSnafu {
                node_id,
                max_rounds: MAX_RESCAN_ROUNDS,
            }
            .fail();
        }

        ctx.volatile_ctx.rescan_round += 1;
        ctx.volatile_ctx.scan = Some(utils::scan::RegionScan::new(
            &ctx.table_metadata_manager,
            node_id,
            ctx.persistent_ctx.parallelism,
            ctx.persistent_ctx.parallelism * SCAN_BUFFER_FACTOR,
        ));
        ctx.volatile_ctx.follower_count = 0;

        Ok(())
    }

    /// Reads only the next bounded window. A read failure invalidates the scan so
    /// retry starts from authoritative metadata instead of losing buffered entries.
    async fn read_next_group(
        &mut self,
        ctx: &mut Context,
        max_regions: usize,
    ) -> Result<Option<Vec<RegionId>>> {
        let Some(mut scan) = ctx.volatile_ctx.scan.take() else {
            return Ok(None);
        };
        let mut next = scan
            .next_group(
                |region_id, role| {
                    !ctx.region_migration_manager.supports_region_role(role)
                        || ctx.volatile_ctx.failed_regions.contains(&region_id)
                },
                max_regions,
            )
            .await?;
        // A rebuilt scan may encounter regions already prepared before a read error.
        if let Some(group) = &mut next {
            group.retain(|region| {
                !self
                    .batches
                    .iter()
                    .any(|batch| batch.region_ids.contains(region))
            });
        }
        ctx.volatile_ctx.follower_count = scan.follower_count();
        ctx.volatile_ctx.scan = Some(scan);
        Ok(next)
    }

    /// Fills this round's region budget, retaining partial work on retryable errors.
    async fn prepare_batches(&mut self, ctx: &mut Context) -> Result<()> {
        let mut selection_inputs = None;
        loop {
            utils::ensure_drain_deadline(ctx)?;
            if !self.region_group.is_empty() {
                let batches = self.prepare_migrations(ctx, &mut selection_inputs).await?;
                self.batches.extend(batches);
                self.region_group.clear();
            }
            let prepared_regions = self
                .batches
                .iter()
                .map(|batch| batch.region_ids.len())
                .sum::<usize>();
            if prepared_regions >= ctx.persistent_ctx.parallelism {
                break;
            }
            if ctx.volatile_ctx.scan.is_none() {
                self.start_scan(ctx)?;
            }
            let Some(group) = self
                .read_next_group(ctx, ctx.persistent_ctx.parallelism - prepared_regions)
                .await?
            else {
                break;
            };
            self.region_group = group;
        }
        utils::ensure_drain_deadline(ctx)?;
        Ok(())
    }

    /// Selects destinations within the current group and prepares complete migration batches.
    async fn prepare_migrations(
        &mut self,
        ctx: &mut Context,
        selection_inputs: &mut Option<utils::SelectionInputs>,
    ) -> Result<Vec<RegionMigrationTaskBatch>> {
        let routes = self.read_routes_to_drain(ctx).await?;
        if routes.is_empty() {
            return Ok(Vec::new());
        }
        let targets = match ctx.persistent_ctx.target_node_id {
            Some(target) => utils::assign_pinned_peer(ctx, target, routes).await?,
            None => {
                let inputs = match selection_inputs {
                    Some(inputs) => inputs,
                    None => match utils::SelectionInputs::load(
                        ctx.affinity_resolver.as_deref(),
                        &ctx.node_scheduling_manager,
                        ctx.persistent_ctx.node_id,
                    )
                    .await
                    {
                        Ok(inputs) => selection_inputs.insert(inputs),
                        Err(error) => {
                            let regions = routes
                                .iter()
                                .map(|route| route.region.id)
                                .collect::<Vec<_>>();
                            ctx.handle_migration_error(error, &regions)?;
                            return Ok(Vec::new());
                        }
                    },
                };
                utils::select_peers(ctx, inputs, routes).await?
            }
        };
        Ok(utils::build_migration_batches(
            ctx.persistent_ctx.node_id,
            targets,
        ))
    }

    /// Reads the current routes of regions eligible for drain in this scan group.
    async fn read_routes_to_drain(&self, ctx: &mut Context) -> Result<Vec<RegionRoute>> {
        let mut routes = Vec::new();
        for region_id in self.region_group.iter().copied() {
            // The scan emitted this group, so busy regions will be revisited on its confirmation scan.
            if ctx.volatile_ctx.failed_regions.contains(&region_id)
                || ctx.region_migration_manager.tracker().contains(region_id)
            {
                continue;
            }
            match utils::read_route_to_drain(
                &ctx.table_metadata_manager,
                &ctx.region_migration_manager,
                ctx.persistent_ctx.node_id,
                region_id,
            )
            .await
            {
                Ok(Some(route)) => routes.push(route),
                Ok(None) => {}
                Err(error) => ctx.handle_migration_error(error, &[region_id])?,
            }
        }
        Ok(routes)
    }
}

#[async_trait::async_trait]
#[typetag::serde]
impl State for DrainDatanodeCursor {
    async fn next(
        &mut self,
        ctx: &mut Context,
        _procedure_ctx: &ProcedureContext,
    ) -> Result<(Box<dyn State>, Status)> {
        loop {
            self.prepare_batches(ctx).await?;
            if !self.batches.is_empty() {
                let batches = std::mem::take(&mut self.batches);
                return Ok((Box::new(Dispatch::new(batches)), Status::executing(false)));
            }
            let produced_group = ctx
                .volatile_ctx
                .scan
                .take()
                .is_some_and(|scan| scan.has_produced_group());
            if produced_group {
                // Confirm completion after all work from this scan has settled.
                continue;
            }
            info!(
                "No more migrations to dispatch for datanode {}, followers seen in this scan: {}",
                ctx.persistent_ctx.node_id, ctx.volatile_ctx.follower_count
            );
            return Ok((Box::new(DrainDatanodeEnd), Status::executing(false)));
        }
    }

    fn as_any(&self) -> &dyn Any {
        self
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::time::Duration;

    use api::v1::meta::heartbeat_request::NodeWorkloads;
    use common_meta::cluster::NodeInfo;
    use common_meta::error::Result as MetaResult;
    use common_meta::key::table_route::TableRouteValue;
    use common_meta::key::test_utils::new_test_table_info;
    use common_meta::peer::{Peer, PeerDiscovery};
    use common_procedure::Status;
    use common_time::util::current_time_millis;
    use common_wal::options::{KafkaWalOptions, WalOptions};
    use store_api::storage::RegionId;

    use crate::error;
    use crate::key::NodeSchedulingRole;
    use crate::procedure::drain_datanode::cursor::DrainDatanodeCursor;
    use crate::procedure::drain_datanode::dispatch::Dispatch;
    use crate::procedure::drain_datanode::drain_datanode_end::DrainDatanodeEnd;
    use crate::procedure::drain_datanode::test_util::{
        TestEnv, assert_migrated_regions, create_kafka_table, follower_region, leader_region,
        new_persistent_context,
    };
    use crate::procedure::drain_datanode::{DrainDatanodeStrategy, MAX_RESCAN_ROUNDS, State};
    use crate::procedure::region_migration::DEFAULT_REGION_MIGRATION_TIMEOUT;
    use crate::procedure::region_migration::manager::{
        RegionMigrationProcedureTask, RegionMigrationTriggerReason,
    };
    use crate::procedure::region_migration::test_util::TestingEnv;
    use crate::procedure::region_migration::utils::RegionMigrationTaskBatch;

    fn dispatch_regions(state: &dyn State) -> Vec<RegionId> {
        state
            .as_any()
            .downcast_ref::<Dispatch>()
            .unwrap()
            .batches
            .iter()
            .flat_map(|batch| batch.region_ids.iter().copied())
            .collect()
    }

    async fn wait_until_deadline(deadline_ms: i64) {
        tokio::time::timeout(Duration::from_secs(5), async {
            while current_time_millis() < deadline_ms {
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
        })
        .await
        .expect("the deadline should elapse");
    }

    struct FailingDiscovery {
        deadline_ms: i64,
        calls: AtomicUsize,
    }

    #[async_trait::async_trait]
    impl PeerDiscovery for FailingDiscovery {
        async fn active_frontends(&self) -> MetaResult<Vec<NodeInfo>> {
            unreachable!()
        }

        async fn active_datanodes(
            &self,
            _filter: Option<for<'a> fn(&'a NodeWorkloads) -> bool>,
        ) -> MetaResult<Vec<NodeInfo>> {
            let call = self.calls.fetch_add(1, Ordering::Relaxed);
            if call == 1 {
                wait_until_deadline(self.deadline_ms).await;
            }
            common_meta::error::ElectionNoLeaderSnafu.fail()
        }

        async fn active_flownodes(
            &self,
            _filter: Option<for<'a> fn(&'a NodeWorkloads) -> bool>,
        ) -> MetaResult<Vec<NodeInfo>> {
            unreachable!()
        }
    }

    #[tokio::test]
    async fn test_automatic_drain_prefers_affinity_and_selects_once_per_group() {
        use std::collections::HashSet;

        use common_meta::affinity::{
            Affinity, AffinityReference, AffinityRequirements, AffinityResolver,
        };

        use common_meta::kv_backend::test_util::MockKvBackendBuilder;
        use common_meta::rpc::store::RangeResponse;

        use crate::key::NodeSchedulingKey;
        use crate::metasrv::SelectorContext;
        use crate::node_scheduling::NodeSchedulingManager;
        use crate::selector::round_robin::RoundRobinSelector;
        use crate::selector::{Selector, SelectorOptions};

        struct ZoneAffinity;

        impl Affinity for ZoneAffinity {
            fn matches(&self, requirements: &AffinityRequirements, node: &NodeInfo) -> bool {
                assert_eq!(
                    Some("a"),
                    requirements.attributes().get("zone").map(String::as_str)
                );
                node.peer.id != 2
            }
        }

        struct ZoneResolver {
            result: Option<bool>,
            calls: AtomicUsize,
        }

        #[async_trait::async_trait]
        impl AffinityResolver for ZoneResolver {
            async fn resolve(
                &self,
                references: &[AffinityReference],
            ) -> MetaResult<Vec<Option<AffinityRequirements>>> {
                self.calls.fetch_add(1, Ordering::Relaxed);
                assert_eq!(&[AffinityReference::Datanode(1)], references);
                let Some(has_affinity) = self.result else {
                    return common_meta::error::ElectionNoLeaderSnafu.fail();
                };
                Ok(vec![has_affinity.then(|| {
                    AffinityRequirements::new(HashMap::from([("zone".into(), "a".into())])).unwrap()
                })])
            }
        }

        struct RecordingSelector {
            selector: RoundRobinSelector,
            calls: AtomicUsize,
            excluded: HashSet<u64>,
            has_affinity: bool,
        }

        #[async_trait::async_trait]
        impl Selector for RecordingSelector {
            type Context = SelectorContext;
            type Output = Vec<Peer>;

            async fn select(
                &self,
                ctx: &SelectorContext,
                opts: SelectorOptions<'_>,
            ) -> crate::error::Result<Vec<Peer>> {
                self.calls.fetch_add(1, Ordering::Relaxed);
                assert_eq!(2, opts.min_required_items());
                assert!(opts.allow_duplication());
                assert_eq!(&self.excluded, opts.exclude_peer_ids());
                assert_eq!(self.has_affinity, opts.affinity().is_some());
                self.selector.select(ctx, opts).await
            }
        }

        for (resolver_result, fence_zone_a, target, topic_count) in [
            (Some(true), false, 3, 1),
            (Some(true), true, 2, 1),
            (Some(false), true, 2, 1),
            (None, true, 2, 1),
            (Some(true), false, 3, 2),
        ] {
            let env = TestEnv::new().await;
            let region_count = topic_count * 2;
            create_kafka_table(&env, 1024, region_count, topic_count).await;
            let mut excluded = HashSet::from([1]);
            if fence_zone_a {
                env.node_scheduling_manager
                    .mark_unschedulable(NodeSchedulingRole::Datanode, 3)
                    .await
                    .unwrap();
                excluded.insert(3);
            }
            let resolver = Arc::new(ZoneResolver {
                result: resolver_result,
                calls: AtomicUsize::new(0),
            });
            let selector = Arc::new(RecordingSelector {
                selector: RoundRobinSelector::default(),
                calls: AtomicUsize::new(0),
                excluded,
                has_affinity: resolver_result == Some(true),
            });
            let mut ctx = env.context(new_persistent_context(
                None,
                DrainDatanodeStrategy::FailFast,
            ));
            ctx.selector_ctx.affinity = Arc::new(ZoneAffinity);
            ctx.affinity_resolver = Some(resolver.clone());
            ctx.selector = selector.clone();
            let scheduling_reads = Arc::new(AtomicUsize::new(0));
            if !fence_zone_a {
                // The selector still uses the ordinary scheduling-aware discovery. Count
                // the explicit read that populates the shared dispatch-round exclusions.
                let reads = scheduling_reads.clone();
                ctx.node_scheduling_manager = Arc::new(NodeSchedulingManager::new(Arc::new(
                    MockKvBackendBuilder::default()
                        .range_fn(Arc::new(move |request| {
                            assert_eq!(
                                request.key,
                                NodeSchedulingKey::prefix_key(NodeSchedulingRole::Datanode)
                            );
                            reads.fetch_add(1, Ordering::Relaxed);
                            Ok(RangeResponse {
                                kvs: Vec::new(),
                                more: false,
                            })
                        }))
                        .build()
                        .unwrap(),
                )));
            }

            let (state, _) = DrainDatanodeCursor::default()
                .next(&mut ctx, &TestingEnv::procedure_context())
                .await
                .unwrap();
            let dispatch = state.as_any().downcast_ref::<Dispatch>().unwrap();
            assert_eq!(topic_count as usize, dispatch.batches.len());
            let mut regions = Vec::new();
            for batch in &dispatch.batches {
                assert_eq!(target, batch.to_peer.id);
                regions.extend(batch.region_ids.iter().copied());
            }
            regions.sort_unstable();
            assert_eq!(
                (0..region_count)
                    .map(|index| RegionId::new(1024, index))
                    .collect::<Vec<_>>(),
                regions,
            );
            assert_eq!(1, resolver.calls.load(Ordering::Relaxed));
            assert_eq!(topic_count as usize, selector.calls.load(Ordering::Relaxed));
            if !fence_zone_a {
                assert_eq!(1, scheduling_reads.load(Ordering::Relaxed));
            }
        }
    }

    #[tokio::test]
    async fn test_cursor_batches_followers_with_shared_topic() {
        let env = TestEnv::new().await.with_follower_migration();
        let ids = (0..4).map(|n| RegionId::new(1024, n)).collect::<Vec<_>>();
        env.table_metadata_manager
            .create_table_metadata(
                new_test_table_info(1024),
                TableRouteValue::physical(
                    ids.iter().map(|id| follower_region(*id, 2, 1)).collect(),
                ),
                ids.iter()
                    .map(|id| {
                        (
                            id.region_number(),
                            WalOptions::Kafka(KafkaWalOptions::new("topic".into())),
                        )
                    })
                    .collect(),
            )
            .await
            .unwrap();
        let mut persistent = new_persistent_context(Some(3), DrainDatanodeStrategy::FailFast);
        persistent.parallelism = 3;
        let mut ctx = env.context(persistent);
        let (state, _) = DrainDatanodeCursor::default()
            .next(&mut ctx, &TestingEnv::procedure_context())
            .await
            .unwrap();
        let dispatch = state.as_any().downcast_ref::<Dispatch>().unwrap();
        assert_eq!(1, dispatch.batches.len());
        assert_eq!(&ids[..3], dispatch.batches[0].region_ids);
    }

    #[tokio::test]
    async fn test_cursor_dispatches_followers_only_with_plugin() {
        for installed in [false, true] {
            let env = TestEnv::new().await;
            let env = if installed {
                env.with_follower_migration()
            } else {
                env
            };
            let leader = RegionId::new(1024, 1);
            let follower = RegionId::new(1024, 2);
            env.create_table(vec![
                leader_region(leader, 1),
                follower_region(follower, 2, 1),
            ])
            .await;
            let mut persistent = new_persistent_context(None, DrainDatanodeStrategy::FailFast);
            persistent.parallelism = 2;
            let mut ctx = env.context(persistent);
            let (state, _) = DrainDatanodeCursor::default()
                .next(&mut ctx, &TestingEnv::procedure_context())
                .await
                .unwrap();
            let dispatch = state.as_any().downcast_ref::<Dispatch>().unwrap();
            let expected = if installed {
                vec![leader, follower]
            } else {
                vec![leader]
            };
            assert_eq!(expected, dispatch_regions(state.as_ref()));
            assert_eq!(1, ctx.volatile_ctx.follower_count);
            if installed {
                let task = dispatch
                    .batches
                    .iter()
                    .find(|task| task.region_ids.contains(&follower))
                    .unwrap();
                assert_eq!(vec![follower], task.region_ids);
                assert_eq!(1, task.from_peer.id);
                assert_eq!(3, task.to_peer.id); // The leader on node 2 is excluded.
            }
        }
    }

    #[tokio::test]
    async fn test_cursor_rejects_existing_region_peer() {
        for target in [2, 3] {
            let env = TestEnv::new().await.with_follower_migration();
            let region = RegionId::new(1024, 1);
            let mut route = follower_region(region, 2, 1);
            route.follower_peers.push(Peer::empty(3));
            env.create_table(vec![route]).await;
            let mut ctx = env.context(new_persistent_context(
                Some(target),
                DrainDatanodeStrategy::TryAll,
            ));
            let (state, _) = DrainDatanodeCursor::default()
                .next(&mut ctx, &TestingEnv::procedure_context())
                .await
                .unwrap();
            assert!(state.as_any().is::<DrainDatanodeEnd>());
            assert_eq!(vec![region], ctx.volatile_ctx.failed_regions);
            assert_migrated_regions(&ctx, 0, 0);
        }
    }

    #[tokio::test]
    async fn test_cursor_without_plugin_finishes_follower_only_scan() {
        let env = TestEnv::new().await;
        let region = RegionId::new(1024, 1);
        env.create_table(vec![follower_region(region, 2, 1)]).await;
        let mut ctx = env.context(new_persistent_context(
            None,
            DrainDatanodeStrategy::FailFast,
        ));
        let (state, _) = DrainDatanodeCursor::default()
            .next(&mut ctx, &TestingEnv::procedure_context())
            .await
            .unwrap();
        assert!(state.as_any().is::<DrainDatanodeEnd>());
        assert_eq!(1, ctx.volatile_ctx.rescan_round);
        assert_eq!(1, ctx.volatile_ctx.follower_count);
        assert_migrated_regions(&ctx, 0, 0);
    }

    #[tokio::test(start_paused = true)]
    async fn test_cursor_waits_for_datanode_heartbeats() {
        struct RecoveringDiscovery {
            nodes: Vec<NodeInfo>,
            calls: AtomicUsize,
        }

        #[async_trait::async_trait]
        impl PeerDiscovery for RecoveringDiscovery {
            async fn active_frontends(&self) -> MetaResult<Vec<NodeInfo>> {
                unreachable!()
            }

            async fn active_datanodes(
                &self,
                _filter: Option<for<'a> fn(&'a NodeWorkloads) -> bool>,
            ) -> MetaResult<Vec<NodeInfo>> {
                // First no heartbeats, then only the excluded source, then a destination.
                let call = self.calls.fetch_add(1, Ordering::Relaxed);
                Ok(self.nodes[..call.min(2)].to_vec())
            }

            async fn active_flownodes(
                &self,
                _filter: Option<for<'a> fn(&'a NodeWorkloads) -> bool>,
            ) -> MetaResult<Vec<NodeInfo>> {
                unreachable!()
            }
        }

        let env = TestEnv::new().await;
        let region = RegionId::new(1024, 1);
        env.create_table(vec![leader_region(region, 1)]).await;
        let mut ctx = env.context(new_persistent_context(
            None,
            DrainDatanodeStrategy::FailFast,
        ));
        let mut nodes = ctx
            .selector_ctx
            .peer_discovery
            .active_datanodes(None)
            .await
            .unwrap();
        nodes.sort_by_key(|node| node.peer.id);
        let discovery = Arc::new(RecoveringDiscovery {
            nodes,
            calls: AtomicUsize::new(0),
        });
        ctx.selector_ctx.peer_discovery = discovery.clone();

        let (state, _) = DrainDatanodeCursor::default()
            .next(&mut ctx, &TestingEnv::procedure_context())
            .await
            .unwrap();
        assert_eq!(vec![region], dispatch_regions(state.as_ref()));
        assert_eq!(3, discovery.calls.load(Ordering::Relaxed));
        assert_eq!(1, ctx.volatile_ctx.rescan_round);
        assert!(ctx.volatile_ctx.failed_regions.is_empty());
    }

    #[tokio::test(start_paused = true)]
    async fn test_cursor_does_not_wait_on_discovery_error() {
        let env = TestEnv::new().await;
        env.create_table(vec![leader_region(RegionId::new(1024, 1), 1)])
            .await;
        let mut ctx = env.context(new_persistent_context(
            None,
            DrainDatanodeStrategy::FailFast,
        ));
        let discovery = Arc::new(FailingDiscovery {
            deadline_ms: 0,
            calls: AtomicUsize::new(0),
        });
        ctx.selector_ctx.peer_discovery = discovery.clone();
        let start = tokio::time::Instant::now();
        let error = DrainDatanodeCursor::default()
            .next(&mut ctx, &TestingEnv::procedure_context())
            .await
            .unwrap_err();
        assert!(matches!(error, error::Error::ListActiveDatanodes { .. }));
        assert_eq!(1, discovery.calls.load(Ordering::Relaxed));
        assert!(start.elapsed().is_zero());
    }

    #[tokio::test]
    async fn test_cursor_checks_deadline_after_preparation_failures() {
        let env = TestEnv::new().await;
        let regions = (0..4).map(|i| RegionId::new(1024, i)).collect::<Vec<_>>();
        env.create_table(regions.iter().map(|id| leader_region(*id, 1)).collect())
            .await;
        let mut persistent = new_persistent_context(None, DrainDatanodeStrategy::TryAll);
        persistent.parallelism = 1;
        persistent.deadline_ms = current_time_millis() + 1000;
        let discovery = Arc::new(FailingDiscovery {
            deadline_ms: persistent.deadline_ms,
            calls: AtomicUsize::new(0),
        });
        let mut ctx = env.context(persistent);
        ctx.selector_ctx.peer_discovery = discovery.clone();
        let error = DrainDatanodeCursor::default()
            .next(&mut ctx, &TestingEnv::procedure_context())
            .await
            .unwrap_err();
        assert!(matches!(error, error::Error::ExceededDeadline { .. }));
        assert_eq!(2, discovery.calls.load(Ordering::Relaxed));
        assert_eq!(&regions[..2], ctx.volatile_ctx.failed_regions);
        assert_migrated_regions(&ctx, 0, 0);
    }

    #[tokio::test]
    async fn test_cursor_checks_deadline_after_empty_scan() {
        use common_meta::key::TableMetadataManager;
        use common_meta::kv_backend::test_util::MockKvBackendBuilder;

        let env = TestEnv::new().await;
        let mut ctx = env.context(new_persistent_context(None, DrainDatanodeStrategy::TryAll));
        let deadline_ms = current_time_millis() + 1000;
        ctx.persistent_ctx.deadline_ms = deadline_ms;
        ctx.table_metadata_manager = Arc::new(TableMetadataManager::new(Arc::new(
            MockKvBackendBuilder::default()
                .range_async_fn(Arc::new(move |_| {
                    Box::pin(async move {
                        wait_until_deadline(deadline_ms).await;
                        Ok(common_meta::rpc::store::RangeResponse {
                            kvs: vec![],
                            more: false,
                        })
                    })
                }))
                .build()
                .unwrap(),
        )));
        let error = DrainDatanodeCursor::default()
            .next(&mut ctx, &TestingEnv::procedure_context())
            .await
            .unwrap_err();
        assert!(matches!(error, error::Error::ExceededDeadline { .. }));
        assert_eq!(1, ctx.volatile_ctx.rescan_round);
        assert!(ctx.volatile_ctx.failed_regions.is_empty());
    }

    #[tokio::test]
    async fn test_cursor_rescans_follower_after_leader_migration() {
        let env = TestEnv::new().await.with_follower_migration();
        let id = RegionId::new(1024, 1);
        env.create_table(vec![follower_region(id, 2, 1)]).await;
        let guard = env
            .region_migration_manager
            .tracker()
            .insert_running_procedure(&RegionMigrationProcedureTask::new(
                id,
                Peer::empty(2),
                Peer::empty(3),
                Duration::from_secs(10),
                RegionMigrationTriggerReason::Manual,
            ))
            .unwrap();
        let mut ctx = env.context(new_persistent_context(
            None,
            DrainDatanodeStrategy::FailFast,
        ));
        let procedure_ctx = TestingEnv::procedure_context();
        let mut cursor = DrainDatanodeCursor::default();
        cursor.prepare_batches(&mut ctx).await.unwrap();
        assert!(cursor.batches.is_empty());
        assert_eq!(1, ctx.volatile_ctx.rescan_round);
        drop(guard);
        let (next, _) = cursor.next(&mut ctx, &procedure_ctx).await.unwrap();
        assert_eq!(vec![id], dispatch_regions(next.as_ref()));
        assert_eq!(2, ctx.volatile_ctx.rescan_round);
    }

    #[tokio::test]
    async fn test_drain_datanode_cursor_excludes_running_migrations() {
        for has_pending_region in [false, true] {
            let env = TestEnv::new().await;
            let running = RegionId::new(1024, 1);
            let pending = RegionId::new(1024, 2);
            let failed = RegionId::new(1024, 3);
            let mut routes = vec![leader_region(running, 1), leader_region(failed, 1)];
            if has_pending_region {
                routes.push(leader_region(pending, 1));
            }
            env.create_table(routes).await;
            let guard = env
                .region_migration_manager
                .tracker()
                .insert_running_procedure(&RegionMigrationProcedureTask::new(
                    running,
                    Peer::empty(1),
                    Peer::empty(2),
                    Duration::from_secs(10),
                    RegionMigrationTriggerReason::Manual,
                ))
                .unwrap();
            let mut ctx = env.context(new_persistent_context(
                Some(2),
                DrainDatanodeStrategy::TryAll,
            ));
            ctx.volatile_ctx.failed_regions.push(failed);
            let procedure_ctx = TestingEnv::procedure_context();

            let result = DrainDatanodeCursor::default()
                .next(&mut ctx, &procedure_ctx)
                .await;
            assert_eq!(vec![failed], ctx.volatile_ctx.failed_regions);
            assert_migrated_regions(&ctx, 0, 0);
            if has_pending_region {
                let (next, _) = result.unwrap();
                assert_eq!(vec![pending], dispatch_regions(next.as_ref()));
            } else {
                assert!(matches!(
                    result.unwrap_err(),
                    error::Error::DrainDatanodeRescanExceeded { .. }
                ));
                assert_eq!(MAX_RESCAN_ROUNDS, ctx.volatile_ctx.rescan_round);
                continue;
            }

            // Once the migration releases its guard, an unchanged route needs a new child.
            drop(guard);

            ctx.volatile_ctx.scan = None;
            let (next, _) = DrainDatanodeCursor::default()
                .next(&mut ctx, &procedure_ctx)
                .await
                .unwrap();
            assert!(next.as_any().is::<Dispatch>());
            assert_eq!(vec![running, pending], dispatch_regions(next.as_ref()));
        }
    }

    #[tokio::test]
    async fn test_drain_datanode_cursor_transitions_to_end() {
        let env = TestEnv::new().await;

        let mut ctx = env.context(new_persistent_context(
            Some(2),
            DrainDatanodeStrategy::FailFast,
        ));
        let procedure_ctx = TestingEnv::procedure_context();

        let (next, status) = DrainDatanodeCursor::default()
            .next(&mut ctx, &procedure_ctx)
            .await
            .unwrap();

        assert!(next.as_any().downcast_ref::<DrainDatanodeEnd>().is_some());
        assert!(matches!(status, Status::Executing { persist: false, .. }));
    }

    #[tokio::test]
    async fn test_drain_datanode_cursor_rescan_requeues() {
        let env = TestEnv::new().await;
        let region_id = RegionId::new(1024, 1);
        env.create_table(vec![leader_region(region_id, 1)]).await;

        // A fresh scan discovers regions still led by the source.
        let mut ctx = env.context(new_persistent_context(
            None,
            DrainDatanodeStrategy::FailFast,
        ));
        let procedure_ctx = TestingEnv::procedure_context();

        let (next, status) = DrainDatanodeCursor::default()
            .next(&mut ctx, &procedure_ctx)
            .await
            .unwrap();

        assert!(matches!(status, Status::Executing { .. }));
        assert!(next.as_any().downcast_ref::<Dispatch>().is_some());
        assert_eq!(vec![region_id], dispatch_regions(next.as_ref()));
        assert_eq!(1, ctx.volatile_ctx.rescan_round);
    }

    #[tokio::test]
    async fn test_drain_datanode_cursor_exceeded_rounds() {
        let env = TestEnv::new().await;
        let region_id = RegionId::new(1024, 1);
        env.create_table(vec![leader_region(region_id, 1)]).await;

        let mut ctx = env.context(new_persistent_context(
            None,
            DrainDatanodeStrategy::FailFast,
        ));
        ctx.volatile_ctx.rescan_round = MAX_RESCAN_ROUNDS;
        let procedure_ctx = TestingEnv::procedure_context();

        let error = DrainDatanodeCursor::default()
            .next(&mut ctx, &procedure_ctx)
            .await
            .unwrap_err();

        assert!(matches!(
            error,
            error::Error::DrainDatanodeRescanExceeded { .. }
        ));
        assert!(!error.is_retryable());
    }

    #[tokio::test]
    async fn test_drain_datanode_cursor_ignores_failed_regions() {
        let env = TestEnv::new().await;
        let region_id = RegionId::new(1024, 1);
        env.create_table(vec![leader_region(region_id, 1)]).await;

        let mut ctx = env.context(new_persistent_context(None, DrainDatanodeStrategy::TryAll));
        ctx.volatile_ctx.failed_regions = vec![region_id];
        let procedure_ctx = TestingEnv::procedure_context();

        let (next, status) = DrainDatanodeCursor::default()
            .next(&mut ctx, &procedure_ctx)
            .await
            .unwrap();

        assert!(matches!(status, Status::Executing { .. }));
        assert!(next.as_any().downcast_ref::<DrainDatanodeEnd>().is_some());
    }

    #[tokio::test]
    async fn test_cursor_skips_region_moved_away() {
        let env = TestEnv::new().await;
        let region_id = RegionId::new(1024, 1);
        // The current batch lists the region, but the table route says another datanode leads it.
        env.create_table(vec![leader_region(region_id, 2)]).await;

        let mut ctx = env.context(new_persistent_context(
            Some(3),
            DrainDatanodeStrategy::FailFast,
        ));
        let mut cursor = DrainDatanodeCursor {
            region_group: vec![region_id],
            ..Default::default()
        };
        let procedure_ctx = TestingEnv::procedure_context();

        let (next, status) = cursor.next(&mut ctx, &procedure_ctx).await.unwrap();

        assert!(matches!(status, Status::Executing { .. }));
        assert!(next.as_any().is::<DrainDatanodeEnd>());
    }

    #[tokio::test]
    async fn test_drain_datanode_skips_region_whose_migration_is_running() {
        for scan_before_migration in [false, true] {
            let env = TestEnv::new().await;
            let region_id = RegionId::new(1024, 1);
            env.create_table(vec![leader_region(region_id, 1)]).await;

            let mut ctx = env.context(new_persistent_context(
                Some(2),
                DrainDatanodeStrategy::FailFast,
            ));
            let mut cursor = DrainDatanodeCursor::default();
            if scan_before_migration {
                cursor.start_scan(&mut ctx).unwrap();
                cursor.region_group = cursor.read_next_group(&mut ctx, 1).await.unwrap().unwrap();
                assert_eq!(vec![region_id], cursor.region_group);
            }
            let procedure_ctx = TestingEnv::procedure_context();

            // A manual migration of the same region is already running. Building it keeps the
            // region in the running set of the migration manager until it is dropped.
            let _child = env
                .region_migration_manager
                .build_subprocedure(
                    common_procedure::ProcedureContext::default(),
                    RegionMigrationProcedureTask::new(
                        region_id,
                        Peer::empty(1),
                        Peer::empty(2),
                        Duration::from_secs(10),
                        RegionMigrationTriggerReason::Manual,
                    ),
                )
                .await
                .expect("the manual migration should be buildable");

            let error = cursor.next(&mut ctx, &procedure_ctx).await.unwrap_err();
            assert!(matches!(
                error,
                error::Error::DrainDatanodeRescanExceeded { .. }
            ));
            assert_eq!(MAX_RESCAN_ROUNDS, ctx.volatile_ctx.rescan_round);
            assert!(ctx.volatile_ctx.failed_regions.is_empty());
            assert_migrated_regions(&ctx, 0, 0);
            assert!(env.region_migration_manager.tracker().contains(region_id));
        }
    }

    #[tokio::test]
    async fn test_pinned_drain_resolves_peer_once_per_scan_group() {
        use common_meta::peer::PeerDiscoveryRef;

        struct CountingDiscovery {
            inner: PeerDiscoveryRef,
            calls: AtomicUsize,
        }

        #[async_trait::async_trait]
        impl PeerDiscovery for CountingDiscovery {
            async fn active_frontends(&self) -> MetaResult<Vec<NodeInfo>> {
                self.inner.active_frontends().await
            }

            async fn active_datanodes(
                &self,
                filter: Option<for<'a> fn(&'a NodeWorkloads) -> bool>,
            ) -> MetaResult<Vec<NodeInfo>> {
                self.calls.fetch_add(1, Ordering::Relaxed);
                self.inner.active_datanodes(filter).await
            }

            async fn active_flownodes(
                &self,
                filter: Option<for<'a> fn(&'a NodeWorkloads) -> bool>,
            ) -> MetaResult<Vec<NodeInfo>> {
                self.inner.active_flownodes(filter).await
            }
        }

        for strategy in [
            DrainDatanodeStrategy::FailFast,
            DrainDatanodeStrategy::TryAll,
        ] {
            let env = TestEnv::new().await;
            let regions = (0..4)
                .map(|index| RegionId::new(1024, index))
                .collect::<Vec<_>>();
            let mut routes = regions
                .iter()
                .map(|region| leader_region(*region, 1))
                .collect::<Vec<_>>();
            for route in &mut routes[..2] {
                route.follower_peers.push(Peer::empty(2));
            }
            env.table_metadata_manager
                .create_table_metadata(
                    new_test_table_info(1024),
                    TableRouteValue::physical(routes),
                    regions
                        .iter()
                        .map(|region| {
                            (
                                region.region_number(),
                                WalOptions::Kafka(KafkaWalOptions::new("topic".into())),
                            )
                        })
                        .collect(),
                )
                .await
                .unwrap();
            let mut ctx = env.context(new_persistent_context(Some(2), strategy));
            let discovery = Arc::new(CountingDiscovery {
                inner: ctx.selector_ctx.peer_discovery.clone(),
                calls: AtomicUsize::new(0),
            });
            ctx.selector_ctx.peer_discovery = discovery.clone();

            let result = DrainDatanodeCursor::default()
                .next(&mut ctx, &TestingEnv::procedure_context())
                .await;
            match strategy {
                DrainDatanodeStrategy::FailFast => {
                    let error = result.unwrap_err();
                    assert!(matches!(
                        error,
                        error::Error::DrainDatanodeAbort { failed_regions, .. }
                            if failed_regions == regions[..1]
                    ));
                }
                DrainDatanodeStrategy::TryAll => {
                    let (state, _) = result.unwrap();
                    assert_eq!(regions[2..], dispatch_regions(state.as_ref()));
                    assert_eq!(regions[..2], ctx.volatile_ctx.failed_regions);
                }
            }
            assert_eq!(1, discovery.calls.load(Ordering::Relaxed));
        }
    }

    #[tokio::test]
    async fn test_drain_datanode_fail_fast_on_unschedulable_target() {
        let env = TestEnv::new().await;
        let region_id = RegionId::new(1024, 1);
        env.create_table(vec![leader_region(region_id, 1)]).await;
        env.node_scheduling_manager
            .mark_unschedulable(NodeSchedulingRole::Datanode, 3)
            .await
            .unwrap();

        let mut ctx = env.context(new_persistent_context(
            Some(3),
            DrainDatanodeStrategy::FailFast,
        ));
        let procedure_ctx = TestingEnv::procedure_context();

        let mut cursor = DrainDatanodeCursor::default();
        let error = cursor.next(&mut ctx, &procedure_ctx).await.unwrap_err();

        assert!(matches!(error, error::Error::DrainDatanodeAbort { .. }));
        assert!(!error.is_retryable());
        assert_eq!(vec![region_id], cursor.region_group);
    }

    #[tokio::test]
    async fn test_same_topic_splits_by_eligible_destination() {
        use common_meta::peer::Peer;
        let env = TestEnv::new().await;
        let first = RegionId::new(1024, 0);
        let second = RegionId::new(1024, 1);
        let mut first_route = leader_region(first, 1);
        first_route.follower_peers = vec![Peer::empty(3)];
        let mut second_route = leader_region(second, 1);
        second_route.follower_peers = vec![Peer::empty(2)];
        env.table_metadata_manager
            .create_table_metadata(
                new_test_table_info(1024),
                TableRouteValue::physical(vec![first_route, second_route]),
                HashMap::from([
                    (0, WalOptions::Kafka(KafkaWalOptions::new("topic".into()))),
                    (1, WalOptions::Kafka(KafkaWalOptions::new("topic".into()))),
                ]),
            )
            .await
            .unwrap();
        let mut persistent = new_persistent_context(None, DrainDatanodeStrategy::FailFast);
        persistent.parallelism = 2;
        let mut ctx = env.context(persistent);
        let (dispatch, status) = DrainDatanodeCursor::default()
            .next(&mut ctx, &TestingEnv::procedure_context())
            .await
            .unwrap();
        assert!(matches!(status, Status::Executing { persist: false, .. }));
        let dispatch = dispatch.as_any().downcast_ref::<Dispatch>().unwrap();
        let destinations = dispatch
            .batches
            .iter()
            .map(|batch| (batch.to_peer.id, batch.region_ids.clone()))
            .collect::<Vec<_>>();
        assert_eq!(vec![(2, vec![first]), (3, vec![second])], destinations);
        // The cursor prepares inputs; registration happens only when Dispatch runs.
        assert!(!env.region_migration_manager.tracker().contains(first));
        assert!(!env.region_migration_manager.tracker().contains(second));
    }

    #[tokio::test]
    async fn test_cursor_preserves_prepared_batches_on_scan_retry() {
        use common_meta::key::TableMetadataManager;
        use common_meta::kv_backend::test_util::MockKvBackendBuilder;

        let env = TestEnv::new().await;
        create_kafka_table(&env, 1024, 3, 1).await;
        let mut persistent = new_persistent_context(Some(2), DrainDatanodeStrategy::FailFast);
        persistent.parallelism = 3;
        let mut ctx = env.context(persistent);
        let first = RegionId::new(1024, 0);
        let mut cursor = DrainDatanodeCursor {
            region_group: vec![],
            batches: vec![RegionMigrationTaskBatch {
                region_ids: vec![first],
                from_peer: Peer::empty(1),
                to_peer: Peer::empty(2),
                timeout: Duration::from_secs(10),
                trigger_reason: RegionMigrationTriggerReason::Manual,
            }],
        };
        ctx.table_metadata_manager = Arc::new(TableMetadataManager::new(Arc::new(
            MockKvBackendBuilder::default()
                .range_fn(Arc::new(|_| {
                    common_meta::error::ElectionNoLeaderSnafu.fail()
                }))
                .build()
                .unwrap(),
        )));
        let procedure_ctx = TestingEnv::procedure_context();
        let error = cursor.next(&mut ctx, &procedure_ctx).await.unwrap_err();
        assert!(error.is_retryable());
        assert!(ctx.volatile_ctx.scan.is_none());
        assert_eq!(vec![first], cursor.batches[0].region_ids);
        ctx.table_metadata_manager = env.table_metadata_manager.clone();
        let (dispatch, _) = cursor.next(&mut ctx, &procedure_ctx).await.unwrap();
        let dispatch = dispatch.as_any().downcast_ref::<Dispatch>().unwrap();
        let mut regions = dispatch
            .batches
            .iter()
            .flat_map(|batch| batch.region_ids.iter().copied())
            .collect::<Vec<_>>();
        regions.sort_unstable();
        assert_eq!(
            (0..3).map(|i| RegionId::new(1024, i)).collect::<Vec<_>>(),
            regions
        );
        assert_eq!(2, ctx.volatile_ctx.rescan_round);
    }

    #[tokio::test]
    async fn test_cursor_fills_region_budget_for_kafka_and_local_wal() {
        for kafka in [false, true] {
            let env = TestEnv::new().await;
            if kafka {
                create_kafka_table(&env, 1024, 8, 2).await;
            } else {
                env.create_table(
                    (0..8)
                        .map(|i| leader_region(RegionId::new(1024, i), 1))
                        .collect(),
                )
                .await;
            }
            let mut persistent = new_persistent_context(Some(2), DrainDatanodeStrategy::FailFast);
            persistent.parallelism = 3;
            let mut ctx = env.context(persistent);
            let (dispatch, status) = DrainDatanodeCursor::default()
                .next(&mut ctx, &TestingEnv::procedure_context())
                .await
                .unwrap();
            assert!(matches!(status, Status::Executing { persist: false, .. }));
            let batches = &dispatch
                .as_any()
                .downcast_ref::<Dispatch>()
                .unwrap()
                .batches;
            assert_eq!(
                3,
                batches
                    .iter()
                    .map(|batch| batch.region_ids.len())
                    .sum::<usize>()
            );
            assert_eq!(if kafka { 1 } else { 3 }, batches.len());
            assert!(
                batches
                    .iter()
                    .all(|batch| batch.timeout == DEFAULT_REGION_MIGRATION_TIMEOUT)
            );
            for region in batches.iter().flat_map(|batch| &batch.region_ids) {
                assert!(!env.region_migration_manager.tracker().contains(*region));
            }
        }
    }
    #[tokio::test]
    async fn test_cursor_retains_group_and_batches_on_preparation_retry() {
        use common_meta::key::TableMetadataManager;
        use common_meta::kv_backend::test_util::MockKvBackendBuilder;

        let env = TestEnv::new().await;
        create_kafka_table(&env, 1024, 2, 1).await;
        let first = RegionId::new(1024, 0);
        let second = RegionId::new(1024, 1);
        let mut persistent = new_persistent_context(Some(2), DrainDatanodeStrategy::FailFast);
        persistent.parallelism = 2;
        let mut ctx = env.context(persistent);
        let mut cursor = DrainDatanodeCursor {
            region_group: vec![second],
            batches: vec![RegionMigrationTaskBatch {
                region_ids: vec![first],
                from_peer: Peer::empty(1),
                to_peer: Peer::empty(2),
                timeout: Duration::from_secs(10),
                trigger_reason: RegionMigrationTriggerReason::Manual,
            }],
        };
        ctx.table_metadata_manager = Arc::new(TableMetadataManager::new(Arc::new(
            MockKvBackendBuilder::default()
                .range_fn(Arc::new(|_| {
                    common_meta::error::ElectionNoLeaderSnafu.fail()
                }))
                .build()
                .unwrap(),
        )));
        let procedure_ctx = TestingEnv::procedure_context();
        let error = cursor.next(&mut ctx, &procedure_ctx).await.unwrap_err();
        assert!(error.is_retryable());
        assert_eq!(vec![second], cursor.region_group);
        assert_eq!(vec![first], cursor.batches[0].region_ids);
        ctx.table_metadata_manager = env.table_metadata_manager.clone();
        let (dispatch, _) = cursor.next(&mut ctx, &procedure_ctx).await.unwrap();
        let batches = &dispatch
            .as_any()
            .downcast_ref::<Dispatch>()
            .unwrap()
            .batches;
        assert_eq!(
            vec![first, second],
            batches
                .iter()
                .flat_map(|batch| batch.region_ids.iter().copied())
                .collect::<Vec<_>>()
        );
    }
}
