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

use api::v1::meta::{HeartbeatRequest, RegionLease, Role};
use async_trait::async_trait;
use common_meta::key::TableMetadataManagerRef;
use common_meta::region_keeper::MemoryRegionKeeperRef;
use common_telemetry::error;
use store_api::region_engine::GrantedRegion;
use store_api::storage::RegionId;

use crate::error::Result;
use crate::handler::{HandleControl, HeartbeatAccumulator, HeartbeatHandler};
use crate::metasrv::Context;
use crate::region::RegionLeaseKeeper;
use crate::region::lease_keeper::{
    RegionLeaseInfo, RegionLeaseKeeperRef, RenewRegionLeasesResponse,
};

pub struct RegionLeaseHandler {
    region_lease_seconds: u64,
    region_lease_keeper: RegionLeaseKeeperRef,
    customized_region_lease_renewer: Option<CustomizedRegionLeaseRenewerRef>,
}

pub type CustomizedRegionLeaseRenewerRef = Arc<dyn CustomizedRegionLeaseRenewer>;

pub trait CustomizedRegionLeaseRenewer: Send + Sync {
    /// Returns the leases to grant for the renewed `regions`.
    ///
    /// The handler sets the `candidate_lease_id` and `ownership` of each returned lease from the
    /// entry of `regions` with the same region id, or to `None` if there is no such entry. The
    /// values set by the renewer are ignored.
    fn renew(
        &self,
        ctx: &mut Context,
        regions: HashMap<RegionId, RegionLeaseInfo>,
    ) -> Vec<GrantedRegion>;
}

impl RegionLeaseHandler {
    pub fn new(
        region_lease_seconds: u64,
        table_metadata_manager: TableMetadataManagerRef,
        memory_region_keeper: MemoryRegionKeeperRef,
        customized_region_lease_renewer: Option<CustomizedRegionLeaseRenewerRef>,
    ) -> Self {
        let region_lease_keeper =
            RegionLeaseKeeper::new(table_metadata_manager, memory_region_keeper.clone());

        Self {
            region_lease_seconds,
            region_lease_keeper: Arc::new(region_lease_keeper),
            customized_region_lease_renewer,
        }
    }
}

#[async_trait]
impl HeartbeatHandler for RegionLeaseHandler {
    fn is_acceptable(&self, role: Role) -> bool {
        role == Role::Datanode
    }

    async fn handle(
        &self,
        req: &HeartbeatRequest,
        ctx: &mut Context,
        acc: &mut HeartbeatAccumulator,
    ) -> Result<HandleControl> {
        let Some(stat) = acc.stat.as_ref() else {
            return Ok(HandleControl::Continue);
        };

        let regions = stat.regions();
        let datanode_id = stat.id;

        match self
            .region_lease_keeper
            .renew_region_leases(datanode_id, &regions)
            .await
        {
            Ok(RenewRegionLeasesResponse {
                non_exists,
                renewed,
            }) => {
                let renewed = if let Some(renewer) = &self.customized_region_lease_renewer {
                    let handler_fields = renewed
                        .iter()
                        .map(|(region_id, info)| {
                            (*region_id, (info.candidate_lease_id, info.ownership))
                        })
                        .collect::<HashMap<_, _>>();
                    renewer
                        .renew(ctx, renewed)
                        .into_iter()
                        .map(|region| {
                            let (candidate_lease_id, ownership) = handler_fields
                                .get(&region.region_id)
                                .copied()
                                .unwrap_or_default();
                            GrantedRegion {
                                candidate_lease_id,
                                ownership,
                                ..region
                            }
                            .into()
                        })
                        .collect()
                } else {
                    renewed
                        .into_values()
                        .map(|region_lease_info| GrantedRegion::from(region_lease_info).into())
                        .collect::<Vec<_>>()
                };

                acc.region_lease = Some(RegionLease {
                    regions: renewed,
                    duration_since_epoch: req.duration_since_epoch,
                    lease_seconds: self.region_lease_seconds,
                    closeable_region_ids: non_exists.iter().map(|region| region.as_u64()).collect(),
                });
                acc.inactive_region_ids = non_exists;
            }
            Err(e) => {
                error!(e; "Failed to renew region leases for datanode: {datanode_id:?}, regions: {:?}", regions);
                // If we throw error here, the datanode will be marked as failure by region failure handler.
                // So we only log the error and continue.
            }
        }

        Ok(HandleControl::Continue)
    }
}

#[cfg(test)]
mod test {

    use std::collections::{HashMap, HashSet};
    use std::sync::Arc;

    use common_meta::datanode::{RegionManifestInfo, RegionStat, Stat};
    use common_meta::distributed_time_constants::default_distributed_time_constants;
    use common_meta::key::TableMetadataManager;
    use common_meta::key::table_route::TableRouteValue;
    use common_meta::key::test_utils::new_test_table_info;
    use common_meta::kv_backend::memory::MemoryKvBackend;
    use common_meta::kv_backend::test_util::MockKvBackendBuilder;
    use common_meta::peer::Peer;
    use common_meta::region_keeper::MemoryRegionKeeper;
    use common_meta::rpc::router::{LeaderState, Region, RegionRoute};
    use store_api::region_engine::{RegionOwnership, RegionRole};
    use store_api::storage::RegionId;

    use super::*;
    use crate::metasrv::builder::MetasrvBuilder;

    fn new_test_keeper() -> RegionLeaseKeeper {
        let store = Arc::new(MemoryKvBackend::new());

        let table_metadata_manager = Arc::new(TableMetadataManager::new(store));

        let memory_region_keeper = Arc::new(MemoryRegionKeeper::default());
        RegionLeaseKeeper::new(table_metadata_manager, memory_region_keeper)
    }

    fn new_empty_region_stat(region_id: RegionId, role: RegionRole) -> RegionStat {
        RegionStat {
            id: region_id,
            role,
            rcus: 0,
            wcus: 0,
            approximate_bytes: 0,
            engine: String::new(),
            num_rows: 0,
            memtable_size: 0,
            manifest_size: 0,
            sst_size: 0,
            sst_num: 0,
            index_size: 0,
            region_manifest: RegionManifestInfo::Mito {
                manifest_version: 0,
                flushed_entry_id: 0,
                file_removed_cnt: 0,
            },
            data_topic_latest_entry_id: 0,
            metadata_topic_latest_entry_id: 0,
            written_bytes: 0,
            ingested_parquet_bytes: 0,
            query_cpu_time: 0,
            query_scanned_bytes: 0,
            min_timestamp: None,
            max_timestamp: None,
            has_pending_tails: false,
            compaction_progress: None,
        }
    }

    #[tokio::test]
    async fn test_handle_upgradable_follower() {
        let datanode_id = 1;
        let region_number = 1u32;
        let table_id = 10;
        let region_id = RegionId::new(table_id, region_number);
        let another_region_id = RegionId::new(table_id, region_number + 1);
        let peer = Peer::empty(datanode_id);
        let follower_peer = Peer::empty(datanode_id + 1);
        let table_info = new_test_table_info(table_id);

        let region_routes = vec![RegionRoute {
            region: Region::new_test(region_id),
            leader_peer: Some(peer.clone()),
            follower_peers: vec![follower_peer.clone()],
            ..Default::default()
        }];

        let keeper = new_test_keeper();
        let table_metadata_manager = keeper.table_metadata_manager();

        table_metadata_manager
            .create_table_metadata(
                table_info,
                TableRouteValue::physical(region_routes),
                HashMap::default(),
            )
            .await
            .unwrap();

        let builder = MetasrvBuilder::new();
        let metasrv = builder.build().await.unwrap();
        let ctx = &mut metasrv.new_ctx();

        let acc = &mut HeartbeatAccumulator::default();

        acc.stat = Some(Stat {
            id: peer.id,
            region_stats: vec![
                new_empty_region_stat(region_id, RegionRole::Follower),
                new_empty_region_stat(another_region_id, RegionRole::Follower),
            ],
            ..Default::default()
        });

        let req = HeartbeatRequest {
            duration_since_epoch: 1234,
            ..Default::default()
        };

        let opening_region_keeper = Arc::new(MemoryRegionKeeper::default());

        let handler = RegionLeaseHandler::new(
            default_distributed_time_constants().region_lease.as_secs(),
            table_metadata_manager.clone(),
            opening_region_keeper.clone(),
            None,
        );

        handler.handle(&req, ctx, acc).await.unwrap();

        assert_region_lease(acc, vec![GrantedRegion::new(region_id, RegionRole::Leader)]);
        assert_eq!(acc.inactive_region_ids, HashSet::from([another_region_id]));
        assert_eq!(
            acc.region_lease.as_ref().unwrap().closeable_region_ids,
            vec![another_region_id]
        );

        let acc = &mut HeartbeatAccumulator::default();

        acc.stat = Some(Stat {
            id: follower_peer.id,
            region_stats: vec![
                new_empty_region_stat(region_id, RegionRole::Follower),
                new_empty_region_stat(another_region_id, RegionRole::Follower),
            ],
            ..Default::default()
        });

        handler.handle(&req, ctx, acc).await.unwrap();

        assert_eq!(
            acc.region_lease.as_ref().unwrap().lease_seconds,
            default_distributed_time_constants().region_lease.as_secs()
        );

        assert_region_lease(
            acc,
            vec![GrantedRegion::new(region_id, RegionRole::Follower)],
        );
        assert_eq!(acc.inactive_region_ids, HashSet::from([another_region_id]));
        assert_eq!(
            acc.region_lease.as_ref().unwrap().closeable_region_ids,
            vec![another_region_id]
        );

        let opening_region_id = RegionId::new(table_id, region_number + 2);
        let _guard = opening_region_keeper
            .register_with_role(follower_peer.id, opening_region_id, RegionRole::Follower)
            .unwrap();
        let candidate_region_id = RegionId::new(table_id, region_number + 3);
        let candidate_guard = opening_region_keeper
            .register_candidate_region(follower_peer.id, candidate_region_id)
            .unwrap();

        let acc = &mut HeartbeatAccumulator::default();

        acc.stat = Some(Stat {
            id: follower_peer.id,
            region_stats: vec![
                new_empty_region_stat(region_id, RegionRole::Follower),
                new_empty_region_stat(another_region_id, RegionRole::Follower),
                new_empty_region_stat(opening_region_id, RegionRole::Follower),
                new_empty_region_stat(candidate_region_id, RegionRole::Follower),
            ],
            ..Default::default()
        });

        handler.handle(&req, ctx, acc).await.unwrap();

        assert_eq!(
            acc.region_lease.as_ref().unwrap().lease_seconds,
            default_distributed_time_constants().region_lease.as_secs()
        );

        assert_region_lease(
            acc,
            vec![
                GrantedRegion::new(region_id, RegionRole::Follower),
                GrantedRegion::new(opening_region_id, RegionRole::Follower),
                GrantedRegion {
                    candidate_lease_id: Some(candidate_guard.candidate_lease_id().unwrap()),
                    ..GrantedRegion::new(candidate_region_id, RegionRole::Follower)
                },
            ],
        );
        assert_eq!(acc.inactive_region_ids, HashSet::from([another_region_id]));
        assert_eq!(
            acc.region_lease.as_ref().unwrap().closeable_region_ids,
            vec![another_region_id]
        );
    }

    /// Grants every renewed region except `skipped`, plus `extra`, which is not in the heartbeat.
    /// Each lease has a candidate lease id and an ownership the handler must not keep.
    struct StubRegionLeaseRenewer {
        skipped: RegionId,
        extra: RegionId,
    }

    impl CustomizedRegionLeaseRenewer for StubRegionLeaseRenewer {
        fn renew(
            &self,
            _ctx: &mut Context,
            regions: HashMap<RegionId, RegionLeaseInfo>,
        ) -> Vec<GrantedRegion> {
            regions
                .into_values()
                .filter(|info| info.region_id != self.skipped)
                .map(|info| (info.region_id, info.role))
                .chain([(self.extra, RegionRole::Follower)])
                .map(|(region_id, role)| GrantedRegion {
                    candidate_lease_id: Some(u64::MAX),
                    ownership: Some(RegionOwnership {
                        owner_term: u64::MAX,
                        leader_start_term: u64::MAX,
                    }),
                    ..GrantedRegion::new(region_id, role)
                })
                .collect()
        }
    }

    #[tokio::test]
    async fn test_customized_renewer_leases_carry_candidate_lease_id_and_ownership() {
        let table_id = 10;
        let region_id = RegionId::new(table_id, 1);
        let candidate_region_id = RegionId::new(table_id, 2);
        let skipped_region_id = RegionId::new(table_id, 3);
        let extra_region_id = RegionId::new(table_id, 4);
        let leader_peer = Peer::empty(1);
        let follower_peer = Peer::empty(2);
        let ownership = RegionOwnership {
            owner_term: 7,
            leader_start_term: 5,
        };
        let candidate_ownership = RegionOwnership {
            owner_term: 8,
            leader_start_term: 6,
        };

        let keeper = new_test_keeper();
        let table_metadata_manager = keeper.table_metadata_manager();
        table_metadata_manager
            .create_table_metadata(
                new_test_table_info(table_id),
                TableRouteValue::physical(vec![
                    RegionRoute {
                        region: Region::new_test(region_id),
                        leader_peer: Some(leader_peer.clone()),
                        follower_peers: vec![follower_peer.clone()],
                        ownership: Some(ownership),
                        ..Default::default()
                    },
                    RegionRoute {
                        region: Region::new_test(candidate_region_id),
                        leader_peer: Some(leader_peer),
                        ownership: Some(candidate_ownership),
                        ..Default::default()
                    },
                ]),
                HashMap::default(),
            )
            .await
            .unwrap();

        let opening_region_keeper = Arc::new(MemoryRegionKeeper::default());
        let candidate_guard = opening_region_keeper
            .register_candidate_region(follower_peer.id, candidate_region_id)
            .unwrap();
        let _skipped_guard = opening_region_keeper
            .register_candidate_region(follower_peer.id, skipped_region_id)
            .unwrap();

        let handler = RegionLeaseHandler::new(
            default_distributed_time_constants().region_lease.as_secs(),
            table_metadata_manager.clone(),
            opening_region_keeper,
            Some(Arc::new(StubRegionLeaseRenewer {
                skipped: skipped_region_id,
                extra: extra_region_id,
            })),
        );
        let metasrv = MetasrvBuilder::new().build().await.unwrap();
        let ctx = &mut metasrv.new_ctx();
        let acc = &mut HeartbeatAccumulator::default();
        acc.stat = Some(Stat {
            id: follower_peer.id,
            region_stats: vec![
                new_empty_region_stat(region_id, RegionRole::Follower),
                new_empty_region_stat(candidate_region_id, RegionRole::Follower),
                new_empty_region_stat(skipped_region_id, RegionRole::Follower),
            ],
            ..Default::default()
        });

        handler
            .handle(&HeartbeatRequest::default(), ctx, acc)
            .await
            .unwrap();

        assert_region_lease(
            acc,
            vec![
                GrantedRegion {
                    ownership: Some(ownership),
                    ..GrantedRegion::new(region_id, RegionRole::Follower)
                },
                GrantedRegion {
                    candidate_lease_id: Some(candidate_guard.candidate_lease_id().unwrap()),
                    ownership: Some(candidate_ownership),
                    ..GrantedRegion::new(candidate_region_id, RegionRole::Follower)
                },
                GrantedRegion::new(extra_region_id, RegionRole::Follower),
            ],
        );
    }

    #[tokio::test]

    async fn test_handle_downgradable_leader() {
        let datanode_id = 1;
        let region_number = 1u32;
        let table_id = 10;
        let region_id = RegionId::new(table_id, region_number);
        let another_region_id = RegionId::new(table_id, region_number + 1);
        let no_exist_region_id = RegionId::new(table_id, region_number + 2);
        let peer = Peer::empty(datanode_id);
        let follower_peer = Peer::empty(datanode_id + 1);
        let table_info = new_test_table_info(table_id);

        let ownership = RegionOwnership {
            owner_term: 7,
            leader_start_term: 5,
        };
        let region_routes = vec![
            RegionRoute {
                region: Region::new_test(region_id),
                leader_peer: Some(peer.clone()),
                follower_peers: vec![follower_peer.clone()],
                leader_state: Some(LeaderState::Downgrading),
                leader_down_since: Some(1),
                write_route_policy: None,
                ownership: Some(ownership),
            },
            RegionRoute {
                region: Region::new_test(another_region_id),
                leader_peer: Some(peer.clone()),
                ..Default::default()
            },
        ];

        let keeper = new_test_keeper();
        let table_metadata_manager = keeper.table_metadata_manager();

        table_metadata_manager
            .create_table_metadata(
                table_info,
                TableRouteValue::physical(region_routes),
                HashMap::default(),
            )
            .await
            .unwrap();

        let builder = MetasrvBuilder::new();
        let metasrv = builder.build().await.unwrap();
        let ctx = &mut metasrv.new_ctx();

        let req = HeartbeatRequest {
            duration_since_epoch: 1234,
            ..Default::default()
        };

        let acc = &mut HeartbeatAccumulator::default();

        acc.stat = Some(Stat {
            id: peer.id,
            region_stats: vec![
                new_empty_region_stat(region_id, RegionRole::Leader),
                new_empty_region_stat(another_region_id, RegionRole::Leader),
                new_empty_region_stat(no_exist_region_id, RegionRole::Leader),
            ],
            ..Default::default()
        });

        let handler = RegionLeaseHandler::new(
            default_distributed_time_constants().region_lease.as_secs(),
            table_metadata_manager.clone(),
            Default::default(),
            None,
        );

        handler.handle(&req, ctx, acc).await.unwrap();

        assert_region_lease(
            acc,
            vec![
                // The owner term belongs to the migration target. The lease does not grant it.
                GrantedRegion {
                    ownership: Some(ownership),
                    ..GrantedRegion::new(region_id, RegionRole::DowngradingLeader)
                },
                GrantedRegion::new(another_region_id, RegionRole::Leader),
            ],
        );
        assert_eq!(acc.inactive_region_ids, HashSet::from([no_exist_region_id]));
    }

    #[tokio::test]
    async fn test_handle_staging_leader() {
        let datanode_id = 1;
        let region_number = 1u32;
        let table_id = 10;
        let region_id = RegionId::new(table_id, region_number);
        let peer = Peer::empty(datanode_id);
        let table_info = new_test_table_info(table_id);

        let region_routes = vec![RegionRoute {
            region: Region::new_test(region_id),
            leader_peer: Some(peer.clone()),
            leader_state: Some(LeaderState::Staging),
            ..Default::default()
        }];

        let keeper = new_test_keeper();
        let table_metadata_manager = keeper.table_metadata_manager();

        table_metadata_manager
            .create_table_metadata(
                table_info,
                TableRouteValue::physical(region_routes),
                HashMap::default(),
            )
            .await
            .unwrap();

        let builder = MetasrvBuilder::new();
        let metasrv = builder.build().await.unwrap();
        let ctx = &mut metasrv.new_ctx();

        let req = HeartbeatRequest {
            duration_since_epoch: 1234,
            ..Default::default()
        };

        let acc = &mut HeartbeatAccumulator::default();
        acc.stat = Some(Stat {
            id: peer.id,
            region_stats: vec![new_empty_region_stat(region_id, RegionRole::StagingLeader)],
            ..Default::default()
        });

        let handler = RegionLeaseHandler::new(
            default_distributed_time_constants().region_lease.as_secs(),
            table_metadata_manager.clone(),
            Default::default(),
            None,
        );

        handler.handle(&req, ctx, acc).await.unwrap();

        assert_region_lease(
            acc,
            vec![GrantedRegion::new(region_id, RegionRole::StagingLeader)],
        );
    }

    fn assert_region_lease(acc: &HeartbeatAccumulator, expected: Vec<GrantedRegion>) {
        let region_lease = acc.region_lease.as_ref().unwrap().clone();
        let granted: Vec<GrantedRegion> = region_lease
            .regions
            .into_iter()
            .map(Into::into)
            .collect::<Vec<_>>();

        let granted = granted
            .into_iter()
            .map(|region| (region.region_id, region))
            .collect::<HashMap<_, _>>();

        let expected = expected
            .into_iter()
            .map(|region| (region.region_id, region))
            .collect::<HashMap<_, _>>();

        assert_eq!(granted, expected);
    }

    #[tokio::test]
    async fn test_handle_renew_region_lease_failure() {
        common_telemetry::init_default_ut_logging();
        let kv = MockKvBackendBuilder::default()
            .batch_get_fn(Arc::new(|_| {
                common_meta::error::UnexpectedSnafu {
                    err_msg: "mock err",
                }
                .fail()
            }) as _)
            .build()
            .unwrap();
        let kvbackend = Arc::new(kv);
        let table_metadata_manager = Arc::new(TableMetadataManager::new(kvbackend));

        let datanode_id = 1;
        let region_number = 1u32;
        let table_id = 10;
        let region_id = RegionId::new(table_id, region_number);
        let another_region_id = RegionId::new(table_id, region_number + 1);
        let no_exist_region_id = RegionId::new(table_id, region_number + 2);
        let peer = Peer::empty(datanode_id);

        let builder = MetasrvBuilder::new();
        let metasrv = builder.build().await.unwrap();
        let ctx = &mut metasrv.new_ctx();

        let req = HeartbeatRequest {
            duration_since_epoch: 1234,
            ..Default::default()
        };

        let acc = &mut HeartbeatAccumulator::default();
        acc.stat = Some(Stat {
            id: peer.id,
            region_stats: vec![
                new_empty_region_stat(region_id, RegionRole::Leader),
                new_empty_region_stat(another_region_id, RegionRole::Leader),
                new_empty_region_stat(no_exist_region_id, RegionRole::Leader),
            ],
            ..Default::default()
        });
        let handler = RegionLeaseHandler::new(
            default_distributed_time_constants().region_lease.as_secs(),
            table_metadata_manager.clone(),
            Default::default(),
            None,
        );
        handler.handle(&req, ctx, acc).await.unwrap();

        assert!(acc.region_lease.is_none());
        assert!(acc.inactive_region_ids.is_empty());
    }
}
