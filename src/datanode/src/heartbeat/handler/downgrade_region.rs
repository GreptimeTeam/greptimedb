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

use common_meta::instruction::{
    DowngradeRegion, DowngradeRegionReply, DowngradeRegionsReply, InstructionError,
    InstructionReply,
};
use common_telemetry::tracing::info;
use common_telemetry::{error, warn};
use futures::future::join_all;
use store_api::region_engine::{SetRegionRoleStateResponse, SettableRegionRoleState};
use store_api::region_request::{RegionFlushReason, RegionFlushRequest, RegionRequest};
use store_api::storage::RegionId;

use crate::heartbeat::handler::{HandlerContext, InstructionHandler};

#[derive(Debug, Clone, Copy, Default)]
pub struct DowngradeRegionsHandler;

impl DowngradeRegionsHandler {
    async fn handle_downgrade_region(
        ctx: &HandlerContext,
        DowngradeRegion {
            region_id,
            flush_timeout,
            owner_term: _,
        }: DowngradeRegion,
    ) -> DowngradeRegionReply {
        let Some(writable) = ctx.region_server.is_region_leader(region_id) else {
            warn!("Region: {region_id} is not found");
            return DowngradeRegionReply {
                region_id,
                exists: false,
                ..Default::default()
            };
        };

        let region_server_moved = ctx.region_server.clone();

        // Ignores flush request. A follower already rejects writes, so a failed change below does
        // not leave its write fence unconfirmed.
        if !writable {
            warn!(
                "Region: {region_id} is not writable, flush_timeout: {:?}",
                flush_timeout
            );
            return ctx.downgrade_to_follower_gracefully(region_id).await;
        }

        // If flush_timeout is not set, directly convert region to follower. This change is then the
        // one that fences the leader's writes.
        if flush_timeout.is_none() {
            let reply = ctx.downgrade_to_follower_gracefully(region_id).await;
            return DowngradeRegionReply {
                write_fence_unconfirmed: reply.error.is_some(),
                ..reply
            };
        }

        // Sets region to downgrading,
        // the downgrading region will reject all write requests.
        // However, the downgrading region will still accept read, flush requests.
        match ctx
            .region_server
            .set_region_role_state_gracefully(region_id, SettableRegionRoleState::DowngradingLeader)
            .await
        {
            Ok(SetRegionRoleStateResponse::Success { .. }) => {}
            Ok(SetRegionRoleStateResponse::NotFound) => {
                warn!("Region: {region_id} is not found");
                return DowngradeRegionReply {
                    region_id,
                    exists: false,
                    ..Default::default()
                };
            }
            Ok(SetRegionRoleStateResponse::InvalidTransition(err)) => {
                error!(err; "Failed to convert region to downgrading leader - invalid transition");
                return DowngradeRegionReply {
                    region_id,
                    exists: true,
                    error: Some(InstructionError::from_error(&err)),
                    write_fence_unconfirmed: true,
                    ..Default::default()
                };
            }
            Err(err) => {
                error!(err; "Failed to convert region to downgrading leader");
                return DowngradeRegionReply {
                    region_id,
                    exists: true,
                    error: Some(InstructionError::from_error(&err)),
                    write_fence_unconfirmed: true,
                    ..Default::default()
                };
            }
        }

        let register_result = ctx
            .downgrade_tasks
            .try_register(
                region_id,
                Box::pin(async move {
                    info!("Flush region: {region_id} before converting region to follower");
                    region_server_moved
                        .handle_request(
                            region_id,
                            RegionRequest::Flush(RegionFlushRequest {
                                reason: Some(RegionFlushReason::Downgrading),
                                ..Default::default()
                            }),
                        )
                        .await?;

                    Ok(())
                }),
            )
            .await;

        if register_result.is_busy() {
            warn!("Another flush task is running for the region: {region_id}");
        }

        // The caller bounds the wait; the flush keeps running for a retry to join.
        let mut watcher = register_result.into_watcher();
        match ctx.downgrade_tasks.wait_until_finish(&mut watcher).await {
            Ok(_) => ctx.downgrade_to_follower_gracefully(region_id).await,
            Err(err) => DowngradeRegionReply {
                region_id,
                exists: true,
                error: Some(InstructionError::from_error(&err)),
                ..Default::default()
            },
        }
    }
}

impl InstructionHandler for DowngradeRegionsHandler {
    type Instruction = Vec<DowngradeRegion>;

    async fn handle(
        &self,
        ctx: &HandlerContext,
        downgrade_regions: Self::Instruction,
    ) -> Option<InstructionReply> {
        let futures = downgrade_regions
            .into_iter()
            .map(|downgrade_region| async move {
                let region_id = downgrade_region.region_id;
                let flush_timeout = downgrade_region.flush_timeout;
                let downgrade = Self::handle_downgrade_region(ctx, downgrade_region);
                // One bound, no shorter than the metasrv's, covers the flush and the change to
                // Follower, so an abandoned downgrade stops waiting for either.
                let reply = match flush_timeout {
                    Some(timeout) => match tokio::time::timeout(timeout, downgrade).await {
                        Ok(reply) => reply,
                        Err(_) => {
                            warn!("Downgrade region {region_id} timed out after {timeout:?}");
                            let reason = format!(
                                "Downgrade region timeout, region: {region_id}, timeout: {timeout:?}"
                            );
                            DowngradeRegionReply {
                                region_id,
                                exists: true,
                                error: Some(InstructionError::legacy_internal_retryable(reason)),
                                ..Default::default()
                            }
                        }
                    },
                    None => downgrade.await,
                };
                // Read after the downgrade, whose flush persists such rows, and whatever its
                // outcome: rows still outside the WAL are lost if another node takes the region
                // over.
                let has_skip_wal_writes = ctx.region_server.has_skip_wal_writes(reply.region_id);
                DowngradeRegionReply {
                    has_skip_wal_writes,
                    ..reply
                }
            });
        // Join all futures; parallelism is governed by the underlying flush scheduler.
        let results = join_all(futures).await;

        Some(InstructionReply::DowngradeRegions(
            DowngradeRegionsReply::new(results),
        ))
    }
}

impl HandlerContext {
    async fn downgrade_to_follower_gracefully(&self, region_id: RegionId) -> DowngradeRegionReply {
        match self
            .region_server
            .set_region_role_state_gracefully(region_id, SettableRegionRoleState::Follower)
            .await
        {
            Ok(SetRegionRoleStateResponse::Success(success)) => DowngradeRegionReply {
                region_id,
                last_entry_id: success.last_entry_id(),
                metadata_last_entry_id: success.metadata_last_entry_id(),
                exists: true,
                ..Default::default()
            },
            Ok(SetRegionRoleStateResponse::NotFound) => {
                warn!("Region: {region_id} is not found");
                DowngradeRegionReply {
                    region_id,
                    exists: false,
                    ..Default::default()
                }
            }
            Ok(SetRegionRoleStateResponse::InvalidTransition(err)) => {
                error!(err; "Failed to convert region to follower - invalid transition");
                DowngradeRegionReply {
                    region_id,
                    exists: true,
                    error: Some(InstructionError::from_error(&err)),
                    ..Default::default()
                }
            }
            Err(err) => {
                error!(err; "Failed to convert region to {}", SettableRegionRoleState::Follower);
                DowngradeRegionReply {
                    region_id,
                    exists: true,
                    error: Some(InstructionError::from_error(&err)),
                    ..Default::default()
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::assert_matches;
    use std::sync::Arc;
    use std::time::Duration;

    use api::v1::Rows;
    use common_error::ext::{BoxedError, RetryHint};
    use common_meta::heartbeat::handler::{HandleControl, HeartbeatResponseHandler};
    use common_meta::heartbeat::mailbox::MessageMeta;
    use common_meta::instruction::{DowngradeRegion, Instruction};
    use common_meta::kv_backend::memory::MemoryKvBackend;
    use common_wal::config::object_store::{
        AckMode, FIXED_DIRECTORY_GENERATION, ObjectStoreWalConfig,
    };
    use common_wal::options::{ObjectStoreWalOptions, WAL_OPTIONS_KEY, WalOptions};
    use log_store::ObjectStoreLogStore;
    use mito2::config::MitoConfig;
    use mito2::engine::MITO_ENGINE_NAME;
    use mito2::engine::listener::EventListener;
    use mito2::test_util::{CreateRequestBuilder, TestEnv, build_rows, rows_schema};
    use object_store::ObjectStore;
    use object_store::services::Memory;
    use store_api::region_engine::{
        RegionEngine, RegionRole, SetRegionRoleStateResponse, SetRegionRoleStateSuccess,
        SettableRegionRoleState,
    };
    use store_api::region_request::{
        AlterKind, RegionAlterRequest, RegionFlushReason, RegionFlushRequest, RegionPutRequest,
        RegionRequest, SetRegionOption,
    };
    use store_api::storage::RegionId;
    use tokio::sync::Notify;
    use tokio::time::Instant;

    use crate::error;
    use crate::heartbeat::handler::downgrade_region::DowngradeRegionsHandler;
    use crate::heartbeat::handler::tests::HeartbeatResponseTestEnv;
    use crate::heartbeat::handler::{
        HandlerContext, InstructionHandler, RegionHeartbeatResponseHandler,
    };
    use crate::tests::{MockRegionEngine, mock_region_server};

    #[tokio::test]
    async fn test_region_not_exist() {
        let mut mock_region_server = mock_region_server();
        let (mock_engine, _) = MockRegionEngine::new(MITO_ENGINE_NAME);
        mock_region_server.register_engine(mock_engine);
        let kv_backend = Arc::new(MemoryKvBackend::new());
        let handler_context = HandlerContext::new_for_test(mock_region_server, kv_backend);
        let region_id = RegionId::new(1024, 1);
        let waits = vec![None, Some(Duration::from_millis(100u64))];

        for flush_timeout in waits {
            let reply = DowngradeRegionsHandler
                .handle(
                    &handler_context,
                    vec![DowngradeRegion {
                        region_id,
                        flush_timeout,
                        owner_term: None,
                    }],
                )
                .await;

            let reply = &reply.unwrap().expect_downgrade_regions_reply()[0];
            assert!(!reply.exists);
            assert!(reply.error.is_none());
            assert!(reply.last_entry_id.is_none());
            assert!(!reply.write_fence_unconfirmed);
        }
    }

    #[tokio::test]
    async fn test_region_readonly() {
        let mock_region_server = mock_region_server();
        let region_id = RegionId::new(1024, 1);
        let (mock_engine, _) =
            MockRegionEngine::with_custom_apply_fn(MITO_ENGINE_NAME, |region_engine| {
                region_engine.mock_role = Some(Some(RegionRole::Follower));
                region_engine.handle_request_mock_fn = Some(Box::new(|_, req| {
                    if let RegionRequest::Flush(_) = req {
                        // Should be unreachable.
                        unreachable!();
                    };

                    Ok(0)
                }));
                region_engine.handle_set_readonly_gracefully_mock_fn = Some(Box::new(|_, _| {
                    Ok(SetRegionRoleStateResponse::success(
                        SetRegionRoleStateSuccess::mito(1024),
                    ))
                }))
            });
        mock_region_server.register_test_region(region_id, mock_engine);
        let kv_backend = Arc::new(MemoryKvBackend::new());
        let handler_context = HandlerContext::new_for_test(mock_region_server, kv_backend);

        let waits = vec![None, Some(Duration::from_millis(100u64))];
        for flush_timeout in waits {
            let reply = DowngradeRegionsHandler
                .handle(
                    &handler_context,
                    vec![DowngradeRegion {
                        region_id,
                        flush_timeout,
                        owner_term: None,
                    }],
                )
                .await;

            let reply = &reply.unwrap().expect_downgrade_regions_reply()[0];
            assert!(reply.exists);
            assert!(reply.error.is_none());
            assert_eq!(reply.last_entry_id.unwrap(), 1024);
            assert!(!reply.write_fence_unconfirmed);
        }
    }

    #[tokio::test]
    async fn test_region_flush_timeout() {
        let mock_region_server = mock_region_server();
        let region_id = RegionId::new(1024, 1);
        let (mock_engine, _) =
            MockRegionEngine::with_custom_apply_fn(MITO_ENGINE_NAME, |region_engine| {
                region_engine.mock_role = Some(Some(RegionRole::Leader));
                region_engine.handle_request_delay = Some(Duration::from_secs(100));
                region_engine.handle_set_readonly_gracefully_mock_fn = Some(Box::new(|_, _| {
                    Ok(SetRegionRoleStateResponse::success(
                        SetRegionRoleStateSuccess::mito(1024),
                    ))
                }))
            });
        mock_region_server.register_test_region(region_id, mock_engine);
        let kv_backend = Arc::new(MemoryKvBackend::new());
        let handler_context = HandlerContext::new_for_test(mock_region_server, kv_backend);

        let flush_timeout = Duration::from_millis(100);
        let reply = DowngradeRegionsHandler
            .handle(
                &handler_context,
                vec![DowngradeRegion {
                    region_id,
                    flush_timeout: Some(flush_timeout),
                    owner_term: None,
                }],
            )
            .await;

        let reply = &reply.unwrap().expect_downgrade_regions_reply()[0];
        assert!(reply.exists);
        assert!(reply.error.as_ref().unwrap().message.contains("timeout"));
        assert!(reply.last_entry_id.is_none());
        assert!(!reply.write_fence_unconfirmed);
    }

    #[tokio::test]
    async fn test_region_flush_timeout_and_retry() {
        let mock_region_server = mock_region_server();
        let region_id = RegionId::new(1024, 1);
        let (mock_engine, _) =
            MockRegionEngine::with_custom_apply_fn(MITO_ENGINE_NAME, |region_engine| {
                region_engine.mock_role = Some(Some(RegionRole::Leader));
                region_engine.handle_request_delay = Some(Duration::from_millis(300));
                region_engine.handle_set_readonly_gracefully_mock_fn = Some(Box::new(|_, _| {
                    Ok(SetRegionRoleStateResponse::success(
                        SetRegionRoleStateSuccess::mito(1024),
                    ))
                }))
            });
        mock_region_server.register_test_region(region_id, mock_engine);
        let kv_backend = Arc::new(MemoryKvBackend::new());
        let handler_context = HandlerContext::new_for_test(mock_region_server, kv_backend);

        let waits = vec![
            Some(Duration::from_millis(100u64)),
            Some(Duration::from_millis(100u64)),
        ];

        for flush_timeout in waits {
            let reply = DowngradeRegionsHandler
                .handle(
                    &handler_context,
                    vec![DowngradeRegion {
                        region_id,
                        flush_timeout,
                        owner_term: None,
                    }],
                )
                .await;

            let reply = &reply.unwrap().expect_downgrade_regions_reply()[0];
            assert!(reply.exists);
            assert!(reply.error.as_ref().unwrap().message.contains("timeout"));
            assert!(reply.last_entry_id.is_none());
        }
        let timer = Instant::now();
        let reply = DowngradeRegionsHandler
            .handle(
                &handler_context,
                vec![DowngradeRegion {
                    region_id,
                    flush_timeout: Some(Duration::from_millis(500)),
                    owner_term: None,
                }],
            )
            .await;
        // Must less than 300 ms.
        assert!(timer.elapsed().as_millis() < 300);

        let reply = &reply.unwrap().expect_downgrade_regions_reply()[0];
        assert!(reply.exists);
        assert!(reply.error.is_none());
        assert_eq!(reply.last_entry_id.unwrap(), 1024);
    }

    #[tokio::test]
    async fn test_region_flush_timeout_and_retry_error() {
        let mock_region_server = mock_region_server();
        let region_id = RegionId::new(1024, 1);
        let (mock_engine, _) =
            MockRegionEngine::with_custom_apply_fn(MITO_ENGINE_NAME, |region_engine| {
                region_engine.mock_role = Some(Some(RegionRole::Leader));
                region_engine.handle_request_delay = Some(Duration::from_millis(300));
                region_engine.handle_request_mock_fn = Some(Box::new(|_, _| {
                    error::UnexpectedSnafu {
                        violated: "mock flush failed",
                    }
                    .fail()
                }));
                region_engine.handle_set_readonly_gracefully_mock_fn = Some(Box::new(|_, _| {
                    Ok(SetRegionRoleStateResponse::success(
                        SetRegionRoleStateSuccess::mito(1024),
                    ))
                }))
            });
        mock_region_server.register_test_region(region_id, mock_engine);
        let kv_backend = Arc::new(MemoryKvBackend::new());
        let handler_context = HandlerContext::new_for_test(mock_region_server, kv_backend);

        let waits = vec![
            Some(Duration::from_millis(100u64)),
            Some(Duration::from_millis(100u64)),
        ];

        for flush_timeout in waits {
            let reply = DowngradeRegionsHandler
                .handle(
                    &handler_context,
                    vec![DowngradeRegion {
                        region_id,
                        flush_timeout,
                        owner_term: None,
                    }],
                )
                .await;
            let reply = &reply.unwrap().expect_downgrade_regions_reply()[0];
            assert!(reply.exists);
            assert!(reply.error.as_ref().unwrap().message.contains("timeout"));
            assert!(reply.last_entry_id.is_none());
        }
        let timer = Instant::now();
        let reply = DowngradeRegionsHandler
            .handle(
                &handler_context,
                vec![DowngradeRegion {
                    region_id,
                    flush_timeout: Some(Duration::from_millis(500)),
                    owner_term: None,
                }],
            )
            .await;
        // Must less than 300 ms.
        assert!(timer.elapsed().as_millis() < 300);
        let reply = &reply.unwrap().expect_downgrade_regions_reply()[0];
        assert!(reply.exists);
        assert!(
            reply
                .error
                .as_ref()
                .unwrap()
                .message
                .contains("flush failed")
        );
        assert!(reply.last_entry_id.is_none());
    }

    #[tokio::test]
    async fn test_set_region_readonly_not_found() {
        let mock_region_server = mock_region_server();
        let region_id = RegionId::new(1024, 1);
        let (mock_engine, _) =
            MockRegionEngine::with_custom_apply_fn(MITO_ENGINE_NAME, |region_engine| {
                region_engine.mock_role = Some(Some(RegionRole::Leader));
                region_engine.handle_set_readonly_gracefully_mock_fn =
                    Some(Box::new(|_, _| Ok(SetRegionRoleStateResponse::NotFound)));
            });
        mock_region_server.register_test_region(region_id, mock_engine);
        let kv_backend = Arc::new(MemoryKvBackend::new());
        let handler_context = HandlerContext::new_for_test(mock_region_server, kv_backend);
        let reply = DowngradeRegionsHandler
            .handle(
                &handler_context,
                vec![DowngradeRegion {
                    region_id,
                    flush_timeout: None,
                    owner_term: None,
                }],
            )
            .await;
        let reply = &reply.unwrap().expect_downgrade_regions_reply()[0];
        assert!(!reply.exists);
        assert!(reply.error.is_none());
        assert!(reply.last_entry_id.is_none());
        assert!(!reply.write_fence_unconfirmed);
    }

    #[tokio::test]
    async fn test_set_region_readonly_error() {
        let mock_region_server = mock_region_server();
        let region_id = RegionId::new(1024, 1);
        let (mock_engine, _) =
            MockRegionEngine::with_custom_apply_fn(MITO_ENGINE_NAME, |region_engine| {
                region_engine.mock_role = Some(Some(RegionRole::Leader));
                region_engine.handle_set_readonly_gracefully_mock_fn = Some(Box::new(|_, _| {
                    error::UnexpectedSnafu {
                        violated: "Failed to set region to readonly",
                    }
                    .fail()
                }));
            });
        mock_region_server.register_test_region(region_id, mock_engine);
        let kv_backend = Arc::new(MemoryKvBackend::new());
        let handler_context = HandlerContext::new_for_test(mock_region_server, kv_backend);
        let reply = DowngradeRegionsHandler
            .handle(
                &handler_context,
                vec![DowngradeRegion {
                    region_id,
                    flush_timeout: None,
                    owner_term: None,
                }],
            )
            .await;
        let reply = &reply.unwrap().expect_downgrade_regions_reply()[0];
        assert!(reply.exists);
        assert!(
            reply
                .error
                .as_ref()
                .unwrap()
                .message
                .contains("Failed to set region to readonly")
        );
        assert!(reply.last_entry_id.is_none());
        assert!(reply.write_fence_unconfirmed);
    }

    #[derive(Debug, Clone, Copy)]
    enum RoleChange {
        Success,
        NotFound,
        InvalidTransition,
        Error,
    }

    impl RoleChange {
        fn response(self) -> error::Result<SetRegionRoleStateResponse> {
            match self {
                RoleChange::Success => Ok(SetRegionRoleStateResponse::success(
                    SetRegionRoleStateSuccess::mito(1024),
                )),
                RoleChange::NotFound => Ok(SetRegionRoleStateResponse::NotFound),
                RoleChange::InvalidTransition => Ok(
                    SetRegionRoleStateResponse::invalid_transition(BoxedError::new(
                        error::UnexpectedSnafu {
                            violated: "mock invalid transition",
                        }
                        .build(),
                    )),
                ),
                RoleChange::Error => error::UnexpectedSnafu {
                    violated: "mock role change failed",
                }
                .fail(),
            }
        }
    }

    /// A downgrade reports an unconfirmed write fence only when the role change that fences a
    /// leader's writes fails; a later failure comes after the region stopped accepting writes.
    #[tokio::test]
    async fn test_downgrade_reports_unconfirmed_write_fence_only_if_fencing_change_fails() {
        let timeout = Some(Duration::from_secs(1));
        // Each case: the flush timeout, whether the region is writable, how the changes to
        // DowngradingLeader and to Follower end, whether the flush fails, the injected failure the
        // reply ends in (None for a region that is not found), and the flag the downgrade reports.
        // Without a flush timeout, the change to Follower fences the writes.
        let cases = [
            (
                timeout,
                true,
                RoleChange::InvalidTransition,
                RoleChange::Success,
                false,
                Some("mock invalid transition"),
                true,
            ),
            (
                timeout,
                true,
                RoleChange::Error,
                RoleChange::Success,
                false,
                Some("mock role change failed"),
                true,
            ),
            (
                timeout,
                true,
                RoleChange::NotFound,
                RoleChange::Success,
                false,
                None,
                false,
            ),
            (
                timeout,
                true,
                RoleChange::Success,
                RoleChange::Success,
                true,
                Some("mock flush failed"),
                false,
            ),
            (
                timeout,
                true,
                RoleChange::Success,
                RoleChange::Error,
                false,
                Some("mock role change failed"),
                false,
            ),
            (
                timeout,
                true,
                RoleChange::Success,
                RoleChange::InvalidTransition,
                false,
                Some("mock invalid transition"),
                false,
            ),
            (
                timeout,
                false,
                RoleChange::Error,
                RoleChange::InvalidTransition,
                false,
                Some("mock invalid transition"),
                false,
            ),
            (
                None,
                true,
                RoleChange::Success,
                RoleChange::InvalidTransition,
                false,
                Some("mock invalid transition"),
                true,
            ),
            (
                None,
                false,
                RoleChange::Success,
                RoleChange::InvalidTransition,
                false,
                Some("mock invalid transition"),
                false,
            ),
        ];
        for (flush_timeout, writable, downgrading, follower, flush_fails, failure, expected) in
            cases
        {
            let mock_region_server = mock_region_server();
            let region_id = RegionId::new(1024, 1);
            let (mock_engine, _) =
                MockRegionEngine::with_custom_apply_fn(MITO_ENGINE_NAME, |region_engine| {
                    region_engine.mock_role = Some(Some(if writable {
                        RegionRole::Leader
                    } else {
                        RegionRole::Follower
                    }));
                    region_engine.handle_request_mock_fn = Some(Box::new(move |_, _| {
                        if flush_fails {
                            error::UnexpectedSnafu {
                                violated: "mock flush failed",
                            }
                            .fail()
                        } else {
                            Ok(0)
                        }
                    }));
                    region_engine.handle_set_readonly_gracefully_mock_fn =
                        Some(Box::new(move |_, state| match state {
                            SettableRegionRoleState::DowngradingLeader => downgrading.response(),
                            _ => follower.response(),
                        }));
                });
            mock_region_server.register_test_region(region_id, mock_engine);
            let kv_backend = Arc::new(MemoryKvBackend::new());
            let handler_context = HandlerContext::new_for_test(mock_region_server, kv_backend);

            let reply = DowngradeRegionsHandler
                .handle(
                    &handler_context,
                    vec![DowngradeRegion {
                        region_id,
                        flush_timeout,
                        owner_term: None,
                    }],
                )
                .await;
            let reply = &reply.unwrap().expect_downgrade_regions_reply()[0];
            // Every case ends in the failure its mock injects, not in the handler's timeout.
            match failure {
                Some(failure) => {
                    let error = reply.error.as_ref().unwrap();
                    assert!(error.message.contains(failure), "{reply:?}");
                }
                None => assert!(!reply.exists && reply.error.is_none(), "{reply:?}"),
            }
            assert_eq!(
                expected, reply.write_fence_unconfirmed,
                "timeout: {flush_timeout:?}, writable: {writable}, {downgrading:?}, {follower:?}, flush fails: {flush_fails}, {reply:?}"
            );
        }
    }

    /// Parks an ALTER in Altering until released.
    #[derive(Default)]
    struct AlteringListener {
        altering: Notify,
        release: Notify,
    }

    #[async_trait::async_trait]
    impl EventListener for AlteringListener {
        async fn on_notify_region_change_result_begin(&self, _: RegionId) {
            self.altering.notify_one();
            self.release.notified().await;
        }
    }

    /// A Mito region that an ALTER keeps in Altering refuses the downgrade, and the reply says the
    /// write fence is unconfirmed: the region accepts writes again once the ALTER ends.
    #[tokio::test(flavor = "multi_thread")]
    async fn test_downgrade_refused_while_altering_reports_unconfirmed_write_fence() {
        let mut region_server = mock_region_server();
        let mut engine_env = TestEnv::with_prefix("downgrade-while-altering").await;
        let listener = Arc::new(AlteringListener::default());
        let engine = engine_env
            .create_engine_with(MitoConfig::default(), None, Some(listener.clone()), None)
            .await;
        region_server.register_engine(Arc::new(engine.clone()));
        let region_id = RegionId::new(1024, 1);
        let request = CreateRequestBuilder::new().build();
        region_server
            .handle_request(region_id, RegionRequest::Create(request))
            .await
            .unwrap();
        let alter = RegionAlterRequest {
            kind: AlterKind::DropColumns {
                names: vec!["field_0".to_string()],
            },
        };
        let alter = tokio::spawn({
            let engine = engine.clone();
            async move {
                engine
                    .handle_request(region_id, RegionRequest::Alter(alter))
                    .await
            }
        });
        tokio::time::timeout(Duration::from_secs(10), listener.altering.notified())
            .await
            .unwrap();
        let kv_backend = Arc::new(MemoryKvBackend::new());
        let handler_context = HandlerContext::new_for_test(region_server, kv_backend);

        let reply = DowngradeRegionsHandler
            .handle(
                &handler_context,
                vec![DowngradeRegion {
                    region_id,
                    flush_timeout: Some(Duration::from_secs(10)),
                    owner_term: None,
                }],
            )
            .await;
        listener.release.notify_one();
        let reply = &reply.unwrap().expect_downgrade_regions_reply()[0];
        let error = reply.error.as_ref().unwrap();
        assert_eq!(RetryHint::Retryable, error.retry_hint, "{error:?}");
        assert!(reply.write_fence_unconfirmed);
        alter.await.unwrap().unwrap();
    }

    #[tokio::test]
    async fn test_downgrade_regions() {
        common_telemetry::init_default_ut_logging();

        let mut region_server = mock_region_server();
        let kv_backend = Arc::new(MemoryKvBackend::new());
        let heartbeat_handler =
            RegionHeartbeatResponseHandler::new(region_server.clone(), kv_backend);
        let mut engine_env = TestEnv::with_prefix("downgrade-regions").await;
        let engine = engine_env.create_engine(MitoConfig::default()).await;
        region_server.register_engine(Arc::new(engine.clone()));
        let region_id = RegionId::new(1024, 1);
        let region_id1 = RegionId::new(1024, 2);
        let builder = CreateRequestBuilder::new();
        let create_req = builder.build();
        region_server
            .handle_request(region_id, RegionRequest::Create(create_req))
            .await
            .unwrap();
        let create_req1 = builder.build();
        region_server
            .handle_request(region_id1, RegionRequest::Create(create_req1))
            .await
            .unwrap();
        let meta = MessageMeta::new_test(1, "test", "dn-1", "meta-0");
        let instruction = Instruction::DowngradeRegions(vec![
            DowngradeRegion {
                region_id,
                flush_timeout: Some(Duration::from_secs(1)),
                owner_term: None,
            },
            DowngradeRegion {
                region_id: region_id1,
                flush_timeout: None,
                owner_term: None,
            },
        ]);
        let mut heartbeat_env = HeartbeatResponseTestEnv::new();
        let mut ctx = heartbeat_env.create_handler_ctx((meta, Default::default(), instruction));
        let control = heartbeat_handler.handle(&mut ctx).await.unwrap();
        assert_matches!(control, HandleControl::Continue);

        let (_, reply) = heartbeat_env.receiver.recv().await.unwrap();
        let reply = reply.expect_downgrade_regions_reply();
        assert_eq!(reply[0].region_id, region_id);
        assert!(reply[0].exists);
        assert!(reply[0].error.is_none());
        assert_eq!(reply[0].last_entry_id, Some(0));
        assert_eq!(reply[1].region_id, region_id1);
        assert!(reply[1].exists);
        assert!(reply[1].error.is_none());
        assert_eq!(reply[1].last_entry_id, Some(0));
        assert!(reply.iter().all(|reply| !reply.write_fence_unconfirmed));

        assert_eq!(engine.role(region_id).unwrap(), RegionRole::Follower);
        assert_eq!(engine.role(region_id1).unwrap(), RegionRole::Follower);
    }

    #[tokio::test]
    async fn test_failed_downgrade_flush_reports_skip_wal_writes() {
        let mock_region_server = mock_region_server();
        let region_id = RegionId::new(1024, 1);
        let (mock_engine, _) =
            MockRegionEngine::with_custom_apply_fn(MITO_ENGINE_NAME, |region_engine| {
                region_engine.mock_role = Some(Some(RegionRole::Leader));
                region_engine.mock_skip_wal_writes = true;
                region_engine.handle_request_mock_fn = Some(Box::new(|_, request| {
                    let violated = match request {
                        RegionRequest::Flush(RegionFlushRequest {
                            reason: Some(RegionFlushReason::Downgrading),
                            ..
                        }) => "mock flush failed",
                        _ => "not a downgrade's flush",
                    };
                    error::UnexpectedSnafu { violated }.fail()
                }));
                region_engine.handle_set_readonly_gracefully_mock_fn = Some(Box::new(|_, _| {
                    Ok(SetRegionRoleStateResponse::success(
                        SetRegionRoleStateSuccess::mito(1024),
                    ))
                }))
            });
        mock_region_server.register_test_region(region_id, mock_engine);
        let kv_backend = Arc::new(MemoryKvBackend::new());
        let handler_context = HandlerContext::new_for_test(mock_region_server, kv_backend);

        let reply = DowngradeRegionsHandler
            .handle(
                &handler_context,
                vec![DowngradeRegion {
                    region_id,
                    flush_timeout: Some(Duration::from_secs(1)),
                    owner_term: None,
                }],
            )
            .await;
        let reply = &reply.unwrap().expect_downgrade_regions_reply()[0];
        let error = reply.error.as_ref().unwrap();
        assert!(error.message.contains("mock flush failed"), "{error:?}");
        assert!(reply.has_skip_wal_writes);
    }

    /// A downgrade reports the skip-WAL rows the region still holds after it: a follower cannot
    /// flush them, while a writable leader flushes them and reports none. Rows logged before the
    /// region's options skip the WAL are not reported.
    #[tokio::test]
    async fn test_downgrade_reports_skip_wal_writes_left_after_it() {
        let mut region_server = mock_region_server();
        let mut engine_env = TestEnv::with_prefix("downgrade-skip-wal-writes").await;
        let engine = engine_env.create_engine(MitoConfig::default()).await;
        region_server.register_engine(Arc::new(engine.clone()));
        // Each region: whether its rows skip the WAL, whether it stays a writable leader, whether
        // its options then skip the WAL, and the flag its downgrade reports.
        let regions = [
            (false, false, false, false),
            (true, false, false, true),
            (true, true, false, false),
            (false, false, true, false),
        ];
        for (number, (skip_wal, leader, skip_wal_option, _)) in (1..).zip(regions) {
            let region_id = RegionId::new(1024, number);
            let request = CreateRequestBuilder::new().build();
            let schema = rows_schema(&request);
            region_server
                .handle_request(region_id, RegionRequest::Create(request))
                .await
                .unwrap();
            let put = RegionPutRequest {
                skip_wal,
                rows: Rows {
                    schema,
                    rows: build_rows(0, 3),
                },
                hint: None,
                partition_expr_version: None,
            };
            region_server
                .handle_request(region_id, RegionRequest::Put(put))
                .await
                .unwrap();
            if !leader {
                engine
                    .set_region_role(region_id, RegionRole::Follower)
                    .unwrap();
            }
            if skip_wal_option {
                let alter = RegionAlterRequest {
                    kind: AlterKind::SetRegionOptions {
                        options: vec![SetRegionOption::SkipWal(true)],
                    },
                };
                region_server
                    .handle_request(region_id, RegionRequest::Alter(alter))
                    .await
                    .unwrap();
            }
        }
        let kv_backend = Arc::new(MemoryKvBackend::new());
        let handler_context = HandlerContext::new_for_test(region_server, kv_backend);

        let downgrades = (1..)
            .take(regions.len())
            .map(|number| DowngradeRegion {
                region_id: RegionId::new(1024, number),
                flush_timeout: Some(Duration::from_secs(10)),
                owner_term: None,
            })
            .collect();
        let reply = DowngradeRegionsHandler
            .handle(&handler_context, downgrades)
            .await;
        let replies = reply.unwrap().expect_downgrade_regions_reply();
        assert!(replies.iter().all(|reply| reply.error.is_none()));
        assert_eq!(
            regions.map(|(_, _, _, flag)| flag).to_vec(),
            replies
                .iter()
                .map(|reply| reply.has_skip_wal_writes)
                .collect::<Vec<_>>()
        );
        assert_eq!(
            Some(RegionRole::Follower),
            engine.role(RegionId::new(1024, 3))
        );
    }

    /// A downgrade whose change to Follower cannot finish before its timeout, since the upload of
    /// its last entry never completes, replies with a retryable error that still reports the
    /// skip-WAL rows, and drops the wait.
    #[tokio::test]
    async fn test_downgrade_timeout_releases_the_durability_wait() {
        let config = ObjectStoreWalConfig {
            ack_mode: AckMode::Enqueued,
            ..Default::default()
        };
        let log_store = ObjectStoreLogStore::try_new(
            ObjectStore::new(Memory::default()).unwrap(),
            &config,
            0,
            FIXED_DIRECTORY_GENERATION,
        )
        .await
        .unwrap();
        let mut engine_env = TestEnv::with_prefix("downgrade-timeout").await;
        let engine = engine_env
            .create_engine_with_log_store(MitoConfig::default(), log_store.clone())
            .await;
        let mut region_server = mock_region_server();
        region_server.register_engine(Arc::new(engine.clone()));
        let region_id = RegionId::new(1024, 1);
        let wal_options = WalOptions::ObjectStore(ObjectStoreWalOptions::new(
            config.node_prefix(0, FIXED_DIRECTORY_GENERATION),
        ));
        let request = CreateRequestBuilder::new()
            .insert_option(
                WAL_OPTIONS_KEY,
                &serde_json::to_string(&wal_options).unwrap(),
            )
            .build();
        let schema = rows_schema(&request);
        region_server
            .handle_request(region_id, RegionRequest::Create(request))
            .await
            .unwrap();
        // The logged put is acknowledged once enqueued; its upload never completes.
        log_store.hold_creates();
        for (skip_wal, start) in [(false, 0), (true, 3)] {
            let put = RegionPutRequest {
                skip_wal,
                rows: Rows {
                    schema: schema.clone(),
                    rows: build_rows(start, start + 3),
                },
                hint: None,
                partition_expr_version: None,
            };
            region_server
                .handle_request(region_id, RegionRequest::Put(put))
                .await
                .unwrap();
        }
        engine
            .set_region_role(region_id, RegionRole::Follower)
            .unwrap();
        let references = Arc::strong_count(&log_store);
        let kv_backend = Arc::new(MemoryKvBackend::new());
        let handler_context = HandlerContext::new_for_test(region_server, kv_backend);

        let reply = tokio::time::timeout(
            Duration::from_secs(10),
            DowngradeRegionsHandler.handle(
                &handler_context,
                vec![DowngradeRegion {
                    region_id,
                    flush_timeout: Some(Duration::from_millis(200)),
                    owner_term: None,
                }],
            ),
        )
        .await
        .unwrap();
        let reply = &reply.unwrap().expect_downgrade_regions_reply()[0];
        let error = reply.error.as_ref().unwrap();
        assert_eq!(RetryHint::Retryable, error.retry_hint, "{error:?}");
        assert!(error.message.contains("timeout"), "{error:?}");
        assert!(reply.has_skip_wal_writes);
        tokio::time::timeout(Duration::from_secs(10), async {
            while Arc::strong_count(&log_store) > references {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap();
    }
}
