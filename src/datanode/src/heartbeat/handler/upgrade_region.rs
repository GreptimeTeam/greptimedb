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

use common_error::ext::{BoxedError, ErrorExt};
use common_error::status_code::StatusCode;
use common_meta::instruction::{
    InstructionError, InstructionReply, UpgradeRegion, UpgradeRegionReply, UpgradeRegionsReply,
};
use common_telemetry::{debug, info, warn};
use store_api::region_request::{RegionCatchupRequest, ReplayCheckpoint};
use store_api::storage::RegionId;

use crate::error::Result;
use crate::heartbeat::handler::{HandlerContext, InstructionHandler};

#[derive(Debug, Clone, Copy, Default)]
pub struct UpgradeRegionsHandler {
    pub upgrade_region_parallelism: usize,
}

#[cfg(test)]
impl UpgradeRegionsHandler {
    fn new_test() -> UpgradeRegionsHandler {
        UpgradeRegionsHandler {
            upgrade_region_parallelism: 8,
        }
    }
}

impl UpgradeRegionsHandler {
    fn convert_responses_to_replies(
        responses: Result<Vec<(RegionId, std::result::Result<(), BoxedError>)>>,
        catchup_regions: &[RegionId],
    ) -> Vec<UpgradeRegionReply> {
        match responses {
            Ok(responses) => responses
                .into_iter()
                .map(|(region_id, result)| match result {
                    Ok(()) => UpgradeRegionReply {
                        region_id,
                        ready: true,
                        exists: true,
                        error: None,
                    },
                    Err(err) => {
                        if err.status_code() == StatusCode::RegionNotFound {
                            UpgradeRegionReply {
                                region_id,
                                ready: false,
                                exists: false,
                                error: Some(InstructionError::from_error(&err)),
                            }
                        } else {
                            UpgradeRegionReply {
                                region_id,
                                ready: false,
                                exists: true,
                                error: Some(InstructionError::from_error(&err)),
                            }
                        }
                    }
                })
                .collect::<Vec<_>>(),
            Err(err) => catchup_regions
                .iter()
                .map(|region_id| UpgradeRegionReply {
                    region_id: *region_id,
                    ready: false,
                    exists: true,
                    error: Some(InstructionError::from_error(&err)),
                })
                .collect::<Vec<_>>(),
        }
    }
}

impl UpgradeRegionsHandler {
    // Handles upgrade regions instruction.
    //
    // Returns batch of upgrade region replies, the order of the replies is not guaranteed.
    async fn handle_upgrade_regions(
        &self,
        ctx: &HandlerContext,
        upgrade_regions: Vec<UpgradeRegion>,
    ) -> Vec<UpgradeRegionReply> {
        let num_upgrade_regions = upgrade_regions.len();
        let mut replies = Vec::with_capacity(num_upgrade_regions);
        let mut catchup_requests = Vec::with_capacity(num_upgrade_regions);
        let mut catchup_regions = Vec::with_capacity(num_upgrade_regions);
        let mut timeout = None;

        for upgrade_region in upgrade_regions {
            let Some(confirmed) = ctx
                .region_server
                .is_confirmed_leader(upgrade_region.region_id)
            else {
                // Region is not found.
                debug!("Region {} is not found", upgrade_region.region_id);
                replies.push(UpgradeRegionReply {
                    region_id: upgrade_region.region_id,
                    ready: false,
                    exists: false,
                    error: None,
                });
                continue;
            };

            // Ignores the catchup requests for writable regions, except those a catchup made
            // writable with no Leader lease since: they may lack what the leader has written
            // since, and the engine catches them up again, or, for a catchup of another
            // migration, takes the path of a region that awaits no Leader lease: a handover or
            // takeover hands the region over, and a plain catchup replays.
            if confirmed {
                warn!(
                    "Region {} is writable, ignores the catchup request",
                    upgrade_region.region_id
                );
                replies.push(UpgradeRegionReply {
                    region_id: upgrade_region.region_id,
                    ready: true,
                    exists: true,
                    error: None,
                });
            } else {
                let UpgradeRegion {
                    last_entry_id,
                    metadata_last_entry_id,
                    replay_entry_id,
                    metadata_replay_entry_id,
                    replay_timeout,
                    location_id,
                    candidate_lease_id,
                    ..
                } = upgrade_region;
                match timeout {
                    Some(timeout) => {
                        debug_assert_eq!(timeout, replay_timeout);
                    }
                    None => {
                        // TODO(weny): required the replay_timeout.
                        timeout = Some(replay_timeout);
                    }
                }

                let checkpoint = match (replay_entry_id, metadata_replay_entry_id) {
                    (Some(entry_id), metadata_entry_id) => Some(ReplayCheckpoint {
                        entry_id,
                        metadata_entry_id,
                    }),
                    _ => None,
                };

                catchup_regions.push(upgrade_region.region_id);
                catchup_requests.push((
                    upgrade_region.region_id,
                    RegionCatchupRequest {
                        set_writable: true,
                        entry_id: last_entry_id,
                        metadata_entry_id: metadata_last_entry_id,
                        checkpoint,
                        source_node_id: location_id,
                        candidate_lease_id,
                    },
                ));
            }
        }

        let Some(timeout) = timeout else {
            // No replay timeout, so we don't need to catchup the regions.
            info!("All regions are writable, no need to catchup");
            debug_assert_eq!(replies.len(), num_upgrade_regions);
            return replies;
        };

        match tokio::time::timeout(
            timeout,
            ctx.region_server
                .handle_batch_catchup_requests(self.upgrade_region_parallelism, catchup_requests),
        )
        .await
        {
            Ok(responses) => {
                replies.extend(Self::convert_responses_to_replies(
                    responses,
                    &catchup_regions,
                ));
            }
            Err(_) => {
                replies.extend(catchup_regions.iter().map(|region_id| UpgradeRegionReply {
                    region_id: *region_id,
                    ready: false,
                    exists: true,
                    error: None,
                }));
            }
        }

        replies
    }
}

#[async_trait::async_trait]
impl InstructionHandler for UpgradeRegionsHandler {
    type Instruction = Vec<UpgradeRegion>;

    async fn handle(
        &self,
        ctx: &HandlerContext,
        upgrade_regions: Self::Instruction,
    ) -> Option<InstructionReply> {
        let replies = self.handle_upgrade_regions(ctx, upgrade_regions).await;

        Some(InstructionReply::UpgradeRegions(UpgradeRegionsReply::new(
            replies,
        )))
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::time::Duration;

    use common_meta::instruction::UpgradeRegion;
    use common_meta::kv_backend::memory::MemoryKvBackend;
    use mito2::engine::MITO_ENGINE_NAME;
    use store_api::region_engine::RegionRole;
    use store_api::region_request::RegionRequest;
    use store_api::storage::RegionId;

    use crate::error;
    use crate::heartbeat::handler::upgrade_region::UpgradeRegionsHandler;
    use crate::heartbeat::handler::{HandlerContext, InstructionHandler};
    use crate::tests::{MockRegionEngine, mock_region_server};

    #[tokio::test]
    async fn test_region_not_exist() {
        let mut mock_region_server = mock_region_server();
        let (mock_engine, _) = MockRegionEngine::new(MITO_ENGINE_NAME);
        mock_region_server.register_engine(mock_engine);
        let kv_backend = Arc::new(MemoryKvBackend::new());
        let handler_context = HandlerContext::new_for_test(mock_region_server, kv_backend);

        let region_id = RegionId::new(1024, 1);
        let region_id2 = RegionId::new(1024, 2);
        let replay_timeout = Duration::from_millis(100u64);
        let reply = UpgradeRegionsHandler::new_test()
            .handle(
                &handler_context,
                vec![
                    UpgradeRegion {
                        region_id,
                        replay_timeout,
                        ..Default::default()
                    },
                    UpgradeRegion {
                        region_id: region_id2,
                        replay_timeout,
                        ..Default::default()
                    },
                ],
            )
            .await;

        let replies = &reply.unwrap().expect_upgrade_regions_reply();
        assert_eq!(replies[0].region_id, region_id);
        assert_eq!(replies[1].region_id, region_id2);
        for reply in replies {
            assert!(!reply.exists);
            assert!(reply.error.is_none());
        }
    }

    #[tokio::test]
    async fn test_region_writable() {
        let mock_region_server = mock_region_server();
        let region_id = RegionId::new(1024, 1);
        let region_id2 = RegionId::new(1024, 2);

        let (mock_engine, _) =
            MockRegionEngine::with_custom_apply_fn(MITO_ENGINE_NAME, |region_engine| {
                region_engine.mock_role = Some(Some(RegionRole::Leader));
                region_engine.handle_request_mock_fn = Some(Box::new(|_, _| {
                    // Should be unreachable.
                    unreachable!();
                }));
            });
        mock_region_server.register_test_region(region_id, mock_engine.clone());
        mock_region_server.register_test_region(region_id2, mock_engine);
        let kv_backend = Arc::new(MemoryKvBackend::new());
        let handler_context = HandlerContext::new_for_test(mock_region_server, kv_backend);
        let replay_timeout = Duration::from_millis(100u64);
        let reply = UpgradeRegionsHandler::new_test()
            .handle(
                &handler_context,
                vec![
                    UpgradeRegion {
                        region_id,
                        replay_timeout,
                        ..Default::default()
                    },
                    UpgradeRegion {
                        region_id: region_id2,
                        replay_timeout,
                        ..Default::default()
                    },
                ],
            )
            .await;

        let replies = &reply.unwrap().expect_upgrade_regions_reply();
        assert_eq!(replies[0].region_id, region_id);
        assert_eq!(replies[1].region_id, region_id2);
        for reply in replies {
            assert!(reply.ready);
            assert!(reply.exists);
            assert!(reply.error.is_none());
        }
    }

    #[tokio::test]
    async fn test_location_id_is_the_catchup_source() {
        for location_id in [None, Some(42)] {
            let mock_region_server = mock_region_server();
            let region_id = RegionId::new(1024, 1);
            let (mock_engine, _) =
                MockRegionEngine::with_custom_apply_fn(MITO_ENGINE_NAME, |engine| {
                    engine.mock_role = Some(Some(RegionRole::Follower));
                    engine.handle_request_mock_fn = Some(Box::new(move |_, request| {
                        let store_api::region_request::RegionRequest::Catchup(request) = request
                        else {
                            panic!("expected catchup request");
                        };
                        assert!(request.set_writable);
                        assert_eq!(request.entry_id, Some(10));
                        assert_eq!(request.metadata_entry_id, Some(5));
                        assert_eq!(request.source_node_id, location_id);
                        assert_eq!(request.candidate_lease_id, Some(9));
                        Ok(0)
                    }));
                });
            mock_region_server.register_test_region(region_id, mock_engine);
            let ctx =
                HandlerContext::new_for_test(mock_region_server, Arc::new(MemoryKvBackend::new()));
            let reply = UpgradeRegionsHandler::new_test()
                .handle(
                    &ctx,
                    vec![UpgradeRegion {
                        region_id,
                        last_entry_id: Some(10),
                        metadata_last_entry_id: Some(5),
                        location_id,
                        candidate_lease_id: Some(9),
                        replay_timeout: Duration::from_secs(1),
                        ..Default::default()
                    }],
                )
                .await
                .unwrap();
            let reply = &reply.expect_upgrade_regions_reply()[0];
            assert!(reply.ready);
            assert!(reply.exists);
            assert!(reply.error.is_none());
        }
    }

    #[tokio::test]
    async fn test_writable_region_awaiting_leader_lease_catches_up() {
        let mock_region_server = mock_region_server();
        let region_id = RegionId::new(1024, 1);

        let (mock_engine, mut requests) =
            MockRegionEngine::with_custom_apply_fn(MITO_ENGINE_NAME, |region_engine| {
                region_engine.mock_role = Some(Some(RegionRole::Leader));
                region_engine.mock_confirmed_leader = Some(false);
            });
        mock_region_server.register_test_region(region_id, mock_engine);
        let kv_backend = Arc::new(MemoryKvBackend::new());
        let handler_context = HandlerContext::new_for_test(mock_region_server, kv_backend);
        let reply = UpgradeRegionsHandler::new_test()
            .handle(
                &handler_context,
                vec![UpgradeRegion {
                    region_id,
                    replay_timeout: Duration::from_secs(1),
                    ..Default::default()
                }],
            )
            .await;

        let reply = &reply.unwrap().expect_upgrade_regions_reply()[0];
        assert!(reply.ready);
        assert!(reply.error.is_none());
        let (caught_up, request) = requests.try_recv().unwrap();
        assert_eq!(caught_up, region_id);
        assert!(matches!(request, RegionRequest::Catchup(_)));
    }

    #[tokio::test]
    async fn test_region_not_ready() {
        let mock_region_server = mock_region_server();
        let region_id = RegionId::new(1024, 1);

        let (mock_engine, _) =
            MockRegionEngine::with_custom_apply_fn(MITO_ENGINE_NAME, |region_engine| {
                // Region is not ready.
                region_engine.mock_role = Some(Some(RegionRole::Follower));
                region_engine.handle_request_mock_fn = Some(Box::new(|_, _| Ok(0)));
                // Note: Don't change.
                region_engine.handle_request_delay = Some(Duration::from_secs(100));
            });
        mock_region_server.register_test_region(region_id, mock_engine);
        let kv_backend = Arc::new(MemoryKvBackend::new());
        let handler_context = HandlerContext::new_for_test(mock_region_server, kv_backend);
        let replay_timeout = Duration::from_millis(100u64);
        let reply = UpgradeRegionsHandler::new_test()
            .handle(
                &handler_context,
                vec![UpgradeRegion {
                    region_id,
                    replay_timeout,
                    ..Default::default()
                }],
            )
            .await;

        let reply = &reply.unwrap().expect_upgrade_regions_reply()[0];
        assert!(!reply.ready);
        assert!(reply.exists);
        assert!(reply.error.is_none(), "error: {:?}", reply.error);
    }

    #[tokio::test]
    async fn test_region_not_ready_with_retry() {
        common_telemetry::init_default_ut_logging();
        let mock_region_server = mock_region_server();
        let region_id = RegionId::new(1024, 1);

        let (mock_engine, _) =
            MockRegionEngine::with_custom_apply_fn(MITO_ENGINE_NAME, |region_engine| {
                // Region is not ready.
                region_engine.mock_role = Some(Some(RegionRole::Follower));
                region_engine.handle_request_mock_fn = Some(Box::new(|_, _| Ok(0)));
                region_engine.handle_request_delay = Some(Duration::from_millis(300));
            });
        mock_region_server.register_test_region(region_id, mock_engine);
        let waits = vec![Duration::from_millis(100u64), Duration::from_millis(100u64)];
        let kv_backend = Arc::new(MemoryKvBackend::new());
        let handler_context = HandlerContext::new_for_test(mock_region_server, kv_backend);
        for replay_timeout in waits {
            let reply = UpgradeRegionsHandler::new_test()
                .handle(
                    &handler_context,
                    vec![UpgradeRegion {
                        region_id,
                        replay_timeout,
                        ..Default::default()
                    }],
                )
                .await;

            let reply = &reply.unwrap().expect_upgrade_regions_reply()[0];
            assert!(!reply.ready);
            assert!(reply.exists);
            assert!(reply.error.is_none(), "error: {:?}", reply.error);
        }

        let reply = UpgradeRegionsHandler::new_test()
            .handle(
                &handler_context,
                vec![UpgradeRegion {
                    region_id,
                    replay_timeout: Duration::from_millis(500),
                    ..Default::default()
                }],
            )
            .await;
        let reply = &reply.unwrap().expect_upgrade_regions_reply()[0];
        assert!(reply.ready);
        assert!(reply.exists);
        assert!(reply.error.is_none(), "error: {:?}", reply.error);
    }

    #[tokio::test]
    async fn test_region_error() {
        common_telemetry::init_default_ut_logging();
        let region_id = RegionId::new(1024, 1);

        // With the default (zero) `replay_timeout`, the handler times out before the
        // mock handle's 100ms delay elapses: it didn't wait for handle returns; it
        // had no idea about the error.
        let region_server = mock_region_server();
        let (mock_engine, _) =
            MockRegionEngine::with_custom_apply_fn(MITO_ENGINE_NAME, |region_engine| {
                // Region is not ready.
                region_engine.mock_role = Some(Some(RegionRole::Follower));
                region_engine.handle_request_mock_fn = Some(Box::new(|_, _| {
                    error::UnexpectedSnafu {
                        violated: "mock_error".to_string(),
                    }
                    .fail()
                }));
                // Note: Don't change.
                region_engine.handle_request_delay = Some(Duration::from_millis(100));
            });
        region_server.register_test_region(region_id, mock_engine);
        let kv_backend = Arc::new(MemoryKvBackend::new());
        let handler_context = HandlerContext::new_for_test(region_server, kv_backend);
        let reply = UpgradeRegionsHandler::new_test()
            .handle(
                &handler_context,
                vec![UpgradeRegion {
                    region_id,
                    ..Default::default()
                }],
            )
            .await;

        let reply = &reply.unwrap().expect_upgrade_regions_reply()[0];
        assert!(!reply.ready);
        assert!(reply.exists);
        assert!(reply.error.is_none());

        // With a 200ms `replay_timeout` and a mock handle that returns the error
        // immediately (no delay), the handler waits for the handle and propagates
        // its error deterministically: the catchup future completes on its first
        // poll, so the `replay_timeout` can never fire first. This avoids racing
        // real wall-clock time (a 100ms delay vs 200ms timeout is flaky on
        // Windows CI).
        let mock_region_server = mock_region_server();
        let (mock_engine, _) =
            MockRegionEngine::with_custom_apply_fn(MITO_ENGINE_NAME, |region_engine| {
                // Region is not ready.
                region_engine.mock_role = Some(Some(RegionRole::Follower));
                region_engine.handle_request_mock_fn = Some(Box::new(|_, _| {
                    error::UnexpectedSnafu {
                        violated: "mock_error".to_string(),
                    }
                    .fail()
                }));
            });
        mock_region_server.register_test_region(region_id, mock_engine);
        let kv_backend = Arc::new(MemoryKvBackend::new());
        let handler_context = HandlerContext::new_for_test(mock_region_server, kv_backend);
        let reply = UpgradeRegionsHandler::new_test()
            .handle(
                &handler_context,
                vec![UpgradeRegion {
                    region_id,
                    replay_timeout: Duration::from_millis(200),
                    ..Default::default()
                }],
            )
            .await;

        let reply = &reply.unwrap().expect_upgrade_regions_reply()[0];
        assert!(!reply.ready);
        assert!(reply.exists);
        assert!(reply.error.is_some());
        assert!(reply.error.as_ref().unwrap().message.contains("mock_error"));
    }
}
