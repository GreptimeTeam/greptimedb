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
use std::time::Duration;

use api::v1::meta::MailboxMessage;
use common_error::ext::BoxedError;
use common_meta::distributed_time_constants::default_distributed_time_constants;
use common_meta::instruction::{
    DowngradeRegion, DowngradeRegionReply, DowngradeRegionsReply, Instruction, InstructionReply,
};
use common_procedure::{Context as ProcedureContext, Status};
use common_telemetry::tracing_context::TracingContext;
use common_telemetry::{debug, error, info, warn};
use common_time::util::current_time_millis;
use serde::{Deserialize, Serialize};
use snafu::{OptionExt, ResultExt};
use tokio::time::{Instant, sleep};

use crate::discovery::utils::find_datanode_lease_value;
use crate::error::{self, Result};
use crate::handler::HeartbeatMailbox;
use crate::procedure::region_migration::update_metadata::UpdateMetadata;
use crate::procedure::region_migration::upgrade_candidate_region::UpgradeCandidateRegion;
use crate::procedure::region_migration::{Context, State};
use crate::procedure::utils::instruction_error_result;
use crate::service::mailbox::Channel;

#[derive(Debug, Serialize, Deserialize)]
pub struct DowngradeLeaderRegion {
    // The optimistic retry times.
    optimistic_retry: usize,
    // The retry initial interval.
    retry_initial_interval: Duration,
}

impl Default for DowngradeLeaderRegion {
    fn default() -> Self {
        Self {
            optimistic_retry: 3,
            retry_initial_interval: Duration::from_millis(500),
        }
    }
}

#[async_trait::async_trait]
#[typetag::serde]
impl State for DowngradeLeaderRegion {
    async fn next(
        &mut self,
        ctx: &mut Context,
        _procedure_ctx: &ProcedureContext,
    ) -> Result<(Box<dyn State>, Status)> {
        let now = Instant::now();
        // Ensures the `leader_region_lease_deadline` must exist after recovering.
        ctx.volatile_ctx
            .set_leader_region_lease_deadline(default_distributed_time_constants().region_lease);

        match self.downgrade_region_with_retry(ctx).await {
            Ok(_) => {
                // Do nothing
                info!(
                    "Downgraded region leader success, region: {:?}",
                    ctx.persistent_ctx.region_ids
                );
            }
            Err(err @ error::Error::ExceededDeadline { .. }) => {
                info!(
                    "Downgrade region leader exceeded deadline, region: {:?}",
                    ctx.persistent_ctx.region_ids
                );
                // Rollbacks the metadata if procedure is timeout
                ctx.volatile_ctx.rollback_reason = Some(err.to_string());
                return Ok((Box::new(UpdateMetadata::Rollback), Status::executing(false)));
            }
            Err(err @ error::Error::LeaderHoldsSkipWalWrites { .. }) => {
                warn!(err; "Rolling back the migration of regions {:?}", ctx.persistent_ctx.region_ids);
                // The leader keeps the rows, since the candidate may not recover them.
                ctx.volatile_ctx.rollback_reason = Some(err.to_string());
                return Ok((Box::new(UpdateMetadata::Rollback), Status::executing(false)));
            }
            Err(err) => {
                error!(err; "Occurs non-retryable error, region: {:?}", ctx.persistent_ctx.region_ids);
                if let Some(deadline) = ctx.volatile_ctx.leader_region_lease_deadline.as_ref() {
                    info!(
                        "Running into the downgrade region leader slow path, region: {:?}, sleep until {:?}",
                        ctx.persistent_ctx.region_ids, deadline
                    );
                    tokio::time::sleep_until(*deadline).await;
                } else {
                    warn!(
                        "Leader region lease deadline is not set, region: {:?}",
                        ctx.persistent_ctx.region_ids
                    );
                }
            }
        }
        ctx.update_downgrade_leader_region_elapsed(now);

        Ok((
            Box::new(UpgradeCandidateRegion::default()),
            Status::executing(false),
        ))
    }

    fn as_any(&self) -> &dyn Any {
        self
    }
}

impl DowngradeLeaderRegion {
    /// Builds downgrade region instruction.
    fn build_downgrade_region_instruction(
        &self,
        ctx: &Context,
        flush_timeout: Duration,
    ) -> Instruction {
        let region_ids = &ctx.persistent_ctx.region_ids;
        let mut downgrade_regions = Vec::with_capacity(region_ids.len());
        for region_id in region_ids {
            downgrade_regions.push(DowngradeRegion {
                region_id: *region_id,
                flush_timeout: Some(flush_timeout),
            });
        }

        Instruction::DowngradeRegions(downgrade_regions)
    }

    fn handle_downgrade_region_reply(
        &self,
        ctx: &mut Context,
        reply: &DowngradeRegionReply,
        now: &Instant,
    ) -> Result<()> {
        let leader = &ctx.persistent_ctx.from_peer;
        let DowngradeRegionReply {
            region_id,
            last_entry_id,
            metadata_last_entry_id,
            exists,
            error,
            ..
        } = reply;

        if let Some(error) = error {
            return instruction_error_result(
                error,
                format!(
                    "Failed to downgrade the region {} on datanode {:?}, error: {:?}, elapsed: {:?}",
                    region_id,
                    leader,
                    error,
                    now.elapsed()
                ),
            );
        }

        // A closing region is no longer found on the datanode while its in-flight
        // manifest updates may still be written, so a missing region does not prove
        // that the leader has stopped.
        if !exists {
            return error::RetryLaterSnafu {
                reason: format!(
                    "Region {} doesn't exist on datanode {:?}, elapsed: {:?}",
                    region_id,
                    leader,
                    now.elapsed()
                ),
            }
            .fail();
        }

        info!(
            "Region {} leader is downgraded on datanode {:?}, last_entry_id: {:?}, metadata_last_entry_id: {:?}, elapsed: {:?}",
            region_id,
            leader,
            last_entry_id,
            metadata_last_entry_id,
            now.elapsed()
        );

        if let Some(last_entry_id) = last_entry_id {
            debug!(
                "set last_entry_id: {:?}, region_id: {:?}",
                last_entry_id, region_id
            );
            ctx.volatile_ctx
                .set_last_entry_id(*region_id, *last_entry_id);
        }

        if let Some(metadata_last_entry_id) = metadata_last_entry_id {
            ctx.volatile_ctx
                .set_metadata_last_entry_id(*region_id, *metadata_last_entry_id);
        }

        Ok(())
    }

    /// Tries to downgrade a leader region.
    ///
    /// Retry:
    /// - [MailboxTimeout](error::Error::MailboxTimeout), Timeout.
    /// - The Datanode replies, without the `has_skip_wal_writes` flag, with a retryable error.
    /// - The Datanode replies, without an error, that the region doesn't exist. A closing
    ///   region leaves the region map while its manifest write may still be in flight.
    ///
    /// Abort:
    /// - The Datanode replies with a non-retryable error.
    /// - [PusherNotFound](error::Error::PusherNotFound), The datanode is unreachable.
    /// - [PushMessage](error::Error::PushMessage), The receiver is dropped.
    /// - [MailboxReceiver](error::Error::MailboxReceiver), The sender is dropped without sending (impossible).
    /// - [UnexpectedInstructionReply](error::Error::UnexpectedInstructionReply).
    /// - [ExceededDeadline](error::Error::ExceededDeadline)
    /// - [LeaderHoldsSkipWalWrites](error::Error::LeaderHoldsSkipWalWrites), a reply carries the
    ///   `has_skip_wal_writes` flag.
    /// - Invalid JSON.
    async fn downgrade_region(&self, ctx: &mut Context) -> Result<()> {
        let region_ids = &ctx.persistent_ctx.region_ids;
        let operation_timeout =
            ctx.next_operation_timeout()
                .context(error::ExceededDeadlineSnafu {
                    operation: "Downgrade region",
                })?;
        let downgrade_instruction = self.build_downgrade_region_instruction(ctx, operation_timeout);

        let leader = &ctx.persistent_ctx.from_peer;
        let tracing_ctx = TracingContext::from_current_span();
        let msg = MailboxMessage::json_message(
            &format!("Downgrade leader regions: {:?}", region_ids),
            &format!("Metasrv@{}", ctx.server_addr()),
            &format!("Datanode-{}@{}", leader.id, leader.addr),
            common_time::util::current_time_millis(),
            &downgrade_instruction,
            Some(tracing_ctx.to_w3c()),
        )
        .with_context(|_| error::SerializeToJsonSnafu {
            input: downgrade_instruction.to_string(),
        })?;

        let ch = Channel::Datanode(leader.id);
        let now = Instant::now();
        let receiver = ctx.mailbox.send(&ch, msg, operation_timeout).await?;

        match receiver.await {
            Ok(msg) => {
                let reply = HeartbeatMailbox::json_reply(&msg)?;
                info!(
                    "Received downgrade region reply: {:?}, region: {:?}, elapsed: {:?}",
                    reply,
                    region_ids,
                    now.elapsed()
                );
                let InstructionReply::DowngradeRegions(DowngradeRegionsReply { replies }) = reply
                else {
                    return error::UnexpectedInstructionReplySnafu {
                        mailbox_message: msg.to_string(),
                        reason: "expect downgrade region reply",
                    }
                    .fail();
                };

                if let Some(reply) = replies.iter().find(|reply| reply.has_skip_wal_writes) {
                    return error::LeaderHoldsSkipWalWritesSnafu {
                        region_id: reply.region_id,
                        peer_id: leader.id,
                    }
                    .fail();
                }
                let mut result = Ok(());
                for reply in replies {
                    let handled = self.handle_downgrade_region_reply(ctx, &reply, &now);
                    // The first failure in reply order decides the retry; later replies
                    // are still handled so that their last entry ids are recorded.
                    if result.is_ok() {
                        result = handled;
                    }
                }
                result
            }
            Err(error::Error::MailboxTimeout { .. }) => {
                let reason = format!(
                    "Mailbox received timeout for downgrade leader region {region_ids:?} on datanode {:?}, elapsed: {:?}",
                    leader,
                    now.elapsed()
                );
                error::RetryLaterSnafu { reason }.fail()
            }
            Err(err) => Err(err),
        }
    }

    async fn update_leader_region_lease_deadline(&self, ctx: &mut Context) {
        let leader = &ctx.persistent_ctx.from_peer;

        let last_connection_at = match find_datanode_lease_value(&ctx.in_memory, leader.id).await {
            Ok(lease_value) => lease_value.map(|lease_value| lease_value.timestamp_millis),
            Err(err) => {
                error!(err; "Failed to find datanode lease value for datanode: {}, during region migration, region: {:?}", leader, ctx.persistent_ctx.region_ids);
                return;
            }
        };

        if let Some(last_connection_at) = last_connection_at {
            let now = current_time_millis();
            let elapsed = now - last_connection_at;
            let region_lease = default_distributed_time_constants().region_lease;

            // It's safe to update the region leader lease deadline here because:
            // 1. The old region leader has already been marked as downgraded in metadata,
            //    which means any attempts to renew its lease will be rejected.
            // 2. The pusher disconnect time record only gets removed when the datanode (from_peer)
            //    establishes a new heartbeat connection stream.
            if elapsed >= (region_lease.as_secs() * 1000) as i64 {
                ctx.volatile_ctx.reset_leader_region_lease_deadline();
                info!(
                    "Datanode {}({}) has been disconnected for longer than the region lease period ({:?}), reset leader region lease deadline to None, region: {:?}",
                    leader, last_connection_at, region_lease, ctx.persistent_ctx.region_ids
                );
            } else if elapsed > 0 {
                // `now - last_connection_at` < REGION_LEASE_SECS * 1000
                let lease_timeout =
                    region_lease - Duration::from_millis((now - last_connection_at) as u64);
                ctx.volatile_ctx.reset_leader_region_lease_deadline();
                ctx.volatile_ctx
                    .set_leader_region_lease_deadline(lease_timeout);
                info!(
                    "Datanode {}({}) last connected {:?} ago, updated leader region lease deadline to {:?}, region: {:?}",
                    leader,
                    last_connection_at,
                    elapsed,
                    ctx.volatile_ctx.leader_region_lease_deadline,
                    ctx.persistent_ctx.region_ids
                );
            } else {
                warn!(
                    "Datanode {} has invalid last connection timestamp: {} (which is after current time: {}), region: {:?}",
                    leader, last_connection_at, now, ctx.persistent_ctx.region_ids
                )
            }
        } else {
            warn!(
                "Failed to find last connection time for datanode {}, unable to update region lease deadline, region: {:?}",
                leader, ctx.persistent_ctx.region_ids
            )
        }
    }

    /// Downgrades a leader region.
    ///
    /// Fast path:
    /// - Waits for the reply of downgrade instruction.
    ///
    /// Slow path:
    /// - Waits for the lease of the leader region expired.
    ///
    /// Abort:
    /// - ExceededDeadline
    /// - LeaderHoldsSkipWalWrites
    async fn downgrade_region_with_retry(&self, ctx: &mut Context) -> Result<()> {
        let mut retry = 0;

        loop {
            let timer = Instant::now();
            if let Err(err) = self.downgrade_region(ctx).await {
                ctx.update_operations_elapsed(timer);
                retry += 1;
                // Throws the error immediately if the procedure exceeded the deadline.
                if matches!(err, error::Error::ExceededDeadline { .. }) {
                    error!(err; "Failed to downgrade region leader, regions: {:?}, exceeded deadline", ctx.persistent_ctx.region_ids);
                    return Err(err);
                } else if matches!(err, error::Error::LeaderHoldsSkipWalWrites { .. }) {
                    return Err(err);
                } else if matches!(err, error::Error::PusherNotFound { .. }) {
                    // Throws the error immediately if the datanode is unreachable.
                    error!(err; "Failed to downgrade region leader, regions: {:?}, datanode({}) is unreachable(PusherNotFound)", ctx.persistent_ctx.region_ids, ctx.persistent_ctx.from_peer.id);
                    self.update_leader_region_lease_deadline(ctx).await;
                    return Err(err);
                } else if err.is_retryable() && retry < self.optimistic_retry {
                    error!(err; "Failed to downgrade region leader, regions: {:?}, retry later", ctx.persistent_ctx.region_ids);
                    sleep(self.retry_initial_interval).await;
                } else {
                    return Err(BoxedError::new(err)).context(error::DowngradeLeaderSnafu {
                        // TODO(weny): handle multiple regions.
                        region_id: ctx.persistent_ctx.region_ids[0],
                    })?;
                }
            } else {
                ctx.update_operations_elapsed(timer);
                // Resets the deadline.
                ctx.volatile_ctx.reset_leader_region_lease_deadline();
                break;
            }
        }

        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use std::assert_matches;
    use std::collections::HashMap;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};

    use common_error::ext::RetryHint;
    use common_error::status_code::StatusCode;
    use common_meta::instruction::InstructionError;
    use common_meta::key::table_route::TableRouteValue;
    use common_meta::key::test_utils::new_test_table_info;
    use common_meta::peer::Peer;
    use common_meta::rpc::router::{LeaderState, Region, RegionRoute};
    use common_meta::wal_provider::RegionWalOptions;
    use store_api::storage::RegionId;
    use tokio::sync::mpsc::error::TryRecvError;
    use tokio::time::Instant;

    use super::*;
    use crate::error::Error;
    use crate::procedure::region_migration::test_util::{TestingEnv, new_procedure_context};
    use crate::procedure::region_migration::{
        ContextFactory, PersistentContext, RegionMigrationTriggerReason,
    };
    use crate::procedure::test_util::{
        new_close_region_reply, new_downgrade_region_reply, new_downgrade_regions_reply,
        send_mock_reply,
    };

    fn new_persistent_context() -> PersistentContext {
        PersistentContext::new(
            vec![("greptime".into(), "public".into())],
            Peer::empty(1),
            Peer::empty(2),
            vec![RegionId::new(1024, 1)],
            Duration::from_millis(1000),
            RegionMigrationTriggerReason::Unknown,
        )
    }

    async fn prepare_table_metadata(ctx: &Context, wal_options: RegionWalOptions) {
        let region_ids = &ctx.persistent_ctx.region_ids;
        let table_info = new_test_table_info(region_ids[0].table_id());
        let region_routes = region_ids
            .iter()
            .map(|region_id| RegionRoute {
                region: Region::new_test(*region_id),
                leader_peer: Some(ctx.persistent_ctx.from_peer.clone()),
                follower_peers: vec![ctx.persistent_ctx.to_peer.clone()],
                ..Default::default()
            })
            .collect();
        ctx.table_metadata_manager
            .create_table_metadata(
                table_info,
                TableRouteValue::physical(region_routes),
                wal_options,
            )
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn test_datanode_is_unreachable() {
        let state = DowngradeLeaderRegion::default();
        let persistent_context = new_persistent_context();
        let env = TestingEnv::new();
        let mut ctx = env.context_factory().new_context(persistent_context);
        prepare_table_metadata(&ctx, HashMap::default()).await;
        let err = state.downgrade_region(&mut ctx).await.unwrap_err();

        assert_matches!(err, Error::PusherNotFound { .. });
        assert!(!err.is_retryable());
    }

    #[tokio::test]
    async fn test_pusher_dropped() {
        let state = DowngradeLeaderRegion::default();
        let persistent_context = new_persistent_context();
        let from_peer_id = persistent_context.from_peer.id;

        let mut env = TestingEnv::new();
        let mut ctx = env.context_factory().new_context(persistent_context);
        prepare_table_metadata(&ctx, HashMap::default()).await;
        let mailbox_ctx = env.mailbox_context();

        let (tx, rx) = tokio::sync::mpsc::channel(1);

        mailbox_ctx
            .insert_heartbeat_response_receiver(Channel::Datanode(from_peer_id), tx)
            .await;

        drop(rx);

        let err = state.downgrade_region(&mut ctx).await.unwrap_err();

        assert_matches!(err, Error::PushMessage { .. });
        assert!(!err.is_retryable());
    }

    #[tokio::test]
    async fn test_procedure_exceeded_deadline() {
        let mut state = DowngradeLeaderRegion::default();
        let persistent_context = new_persistent_context();
        let env = TestingEnv::new();
        let mut ctx = env.context_factory().new_context(persistent_context);
        prepare_table_metadata(&ctx, HashMap::default()).await;
        ctx.volatile_ctx.metrics.operations_elapsed =
            ctx.persistent_ctx.timeout + Duration::from_secs(1);

        let err = state.downgrade_region(&mut ctx).await.unwrap_err();

        assert_matches!(err, Error::ExceededDeadline { .. });
        assert!(!err.is_retryable());

        let err = state
            .downgrade_region_with_retry(&mut ctx)
            .await
            .unwrap_err();
        assert_matches!(err, Error::ExceededDeadline { .. });
        assert!(!err.is_retryable());

        let procedure_ctx = new_procedure_context();
        let (mut rollback, _) = state.next(&mut ctx, &procedure_ctx).await.unwrap();
        let (mut abort, _) = rollback.next(&mut ctx, &procedure_ctx).await.unwrap();
        let error = abort.next(&mut ctx, &procedure_ctx).await.unwrap_err();
        assert!(error.to_string().contains("Exceeded deadline"), "{error}");
    }

    #[tokio::test]
    async fn test_unexpected_instruction_reply() {
        let state = DowngradeLeaderRegion::default();
        let persistent_context = new_persistent_context();
        let from_peer_id = persistent_context.from_peer.id;

        let mut env = TestingEnv::new();
        let mut ctx = env.context_factory().new_context(persistent_context);
        prepare_table_metadata(&ctx, HashMap::default()).await;
        let mailbox_ctx = env.mailbox_context();
        let mailbox = mailbox_ctx.mailbox().clone();

        let (tx, rx) = tokio::sync::mpsc::channel(1);

        mailbox_ctx
            .insert_heartbeat_response_receiver(Channel::Datanode(from_peer_id), tx)
            .await;

        // Sends an incorrect reply.
        send_mock_reply(mailbox, rx, |id| Ok(new_close_region_reply(id)));

        let err = state.downgrade_region(&mut ctx).await.unwrap_err();

        assert_matches!(err, Error::UnexpectedInstructionReply { .. });
        assert!(!err.is_retryable());
    }

    #[tokio::test]
    async fn test_instruction_exceeded_deadline() {
        let state = DowngradeLeaderRegion::default();
        let persistent_context = new_persistent_context();
        let from_peer_id = persistent_context.from_peer.id;

        let mut env = TestingEnv::new();
        let mut ctx = env.context_factory().new_context(persistent_context);
        prepare_table_metadata(&ctx, HashMap::default()).await;
        let mailbox_ctx = env.mailbox_context();
        let mailbox = mailbox_ctx.mailbox().clone();

        let (tx, rx) = tokio::sync::mpsc::channel(1);

        mailbox_ctx
            .insert_heartbeat_response_receiver(Channel::Datanode(from_peer_id), tx)
            .await;

        send_mock_reply(mailbox, rx, |id| {
            Err(error::MailboxTimeoutSnafu { id }.build())
        });

        let err = state.downgrade_region(&mut ctx).await.unwrap_err();

        assert_matches!(err, Error::RetryLater { .. });
        assert!(err.is_retryable());
    }

    #[tokio::test]
    async fn test_downgrade_region_failed() {
        let state = DowngradeLeaderRegion::default();
        let persistent_context = new_persistent_context();
        let from_peer_id = persistent_context.from_peer.id;

        let mut env = TestingEnv::new();
        let mut ctx = env.context_factory().new_context(persistent_context);
        prepare_table_metadata(&ctx, HashMap::default()).await;
        let mailbox_ctx = env.mailbox_context();
        let mailbox = mailbox_ctx.mailbox().clone();

        let (tx, rx) = tokio::sync::mpsc::channel(1);

        mailbox_ctx
            .insert_heartbeat_response_receiver(Channel::Datanode(from_peer_id), tx)
            .await;

        send_mock_reply(mailbox, rx, |id| {
            Ok(new_downgrade_region_reply(
                id,
                None,
                false,
                Some("test mocked".to_string()),
            ))
        });

        let err = state.downgrade_region(&mut ctx).await.unwrap_err();

        assert_matches!(err, Error::RetryLater { .. });
        assert!(err.is_retryable());
        assert!(format!("{err:?}").contains("test mocked"), "err: {err:?}",);
    }

    #[tokio::test]
    async fn test_downgrade_region_returns_first_failure_of_batch() {
        let missing = DowngradeRegionReply {
            region_id: RegionId::new(1024, 1),
            last_entry_id: None,
            metadata_last_entry_id: None,
            exists: false,
            error: None,
            has_skip_wal_writes: false,
        };
        let failed = DowngradeRegionReply {
            region_id: RegionId::new(1024, 2),
            last_entry_id: None,
            metadata_last_entry_id: None,
            exists: true,
            error: Some(InstructionError::new(
                StatusCode::Internal,
                "non retryable mocked",
                RetryHint::NonRetryable,
            )),
            has_skip_wal_writes: false,
        };
        let downgraded = DowngradeRegionReply {
            region_id: RegionId::new(1024, 3),
            last_entry_id: Some(1),
            metadata_last_entry_id: None,
            exists: true,
            error: None,
            has_skip_wal_writes: false,
        };

        for (replies, retryable) in [
            (
                vec![missing.clone(), failed.clone(), downgraded.clone()],
                true,
            ),
            (vec![failed, missing, downgraded.clone()], false),
        ] {
            let state = DowngradeLeaderRegion::default();
            let persistent_context = new_persistent_context();
            let from_peer_id = persistent_context.from_peer.id;

            let mut env = TestingEnv::new();
            let mut ctx = env.context_factory().new_context(persistent_context);
            prepare_table_metadata(&ctx, HashMap::default()).await;
            let mailbox_ctx = env.mailbox_context();
            let mailbox = mailbox_ctx.mailbox().clone();

            let (tx, rx) = tokio::sync::mpsc::channel(1);

            mailbox_ctx
                .insert_heartbeat_response_receiver(Channel::Datanode(from_peer_id), tx)
                .await;

            send_mock_reply(mailbox, rx, move |id| {
                Ok(new_downgrade_regions_reply(id, replies.clone()))
            });

            let err = state.downgrade_region(&mut ctx).await.unwrap_err();

            assert_eq!(err.is_retryable(), retryable, "err: {err:?}");
            assert_eq!(
                ctx.volatile_ctx.leader_region_last_entry_ids,
                HashMap::from([(downgraded.region_id, 1)])
            );
        }
    }

    #[tokio::test]
    async fn test_downgrade_region_with_retry_fast_path() {
        let state = DowngradeLeaderRegion::default();
        let persistent_context = new_persistent_context();
        let from_peer_id = persistent_context.from_peer.id;

        let mut env = TestingEnv::new();
        let mut ctx = env.context_factory().new_context(persistent_context);
        prepare_table_metadata(&ctx, HashMap::default()).await;
        let mailbox_ctx = env.mailbox_context();
        let mailbox = mailbox_ctx.mailbox().clone();

        let (tx, mut rx) = tokio::sync::mpsc::channel(1);

        mailbox_ctx
            .insert_heartbeat_response_receiver(Channel::Datanode(from_peer_id), tx)
            .await;

        common_runtime::spawn_global(async move {
            // retry: 0.
            let resp = rx.recv().await.unwrap().unwrap();
            let reply_id = resp.mailbox_message.unwrap().id;
            mailbox
                .on_recv(
                    reply_id,
                    Err(error::MailboxTimeoutSnafu { id: reply_id }.build()),
                )
                .await
                .unwrap();

            // retry: 1.
            let resp = rx.recv().await.unwrap().unwrap();
            let reply_id = resp.mailbox_message.unwrap().id;
            mailbox
                .on_recv(
                    reply_id,
                    Ok(new_downgrade_region_reply(reply_id, Some(1), true, None)),
                )
                .await
                .unwrap();
        });

        state.downgrade_region_with_retry(&mut ctx).await.unwrap();
        assert_eq!(
            ctx.volatile_ctx
                .leader_region_last_entry_ids
                .get(&RegionId::new(0, 0))
                .cloned(),
            Some(1)
        );
        assert!(ctx.volatile_ctx.leader_region_lease_deadline.is_none());
    }

    #[tokio::test]
    async fn test_downgrade_region_with_retry_slow_path() {
        let state = DowngradeLeaderRegion {
            optimistic_retry: 3,
            retry_initial_interval: Duration::from_millis(100),
        };
        let persistent_context = new_persistent_context();
        let from_peer_id = persistent_context.from_peer.id;

        let mut env = TestingEnv::new();
        let mut ctx = env.context_factory().new_context(persistent_context);
        let mailbox_ctx = env.mailbox_context();
        let mailbox = mailbox_ctx.mailbox().clone();

        let (tx, mut rx) = tokio::sync::mpsc::channel(1);

        mailbox_ctx
            .insert_heartbeat_response_receiver(Channel::Datanode(from_peer_id), tx)
            .await;

        common_runtime::spawn_global(async move {
            for _ in 0..3 {
                let resp = rx.recv().await.unwrap().unwrap();
                let reply_id = resp.mailbox_message.unwrap().id;
                mailbox
                    .on_recv(
                        reply_id,
                        Err(error::MailboxTimeoutSnafu { id: reply_id }.build()),
                    )
                    .await
                    .unwrap();
            }
        });

        ctx.volatile_ctx
            .set_leader_region_lease_deadline(Duration::from_secs(5));
        let expected_deadline = ctx.volatile_ctx.leader_region_lease_deadline.unwrap();
        let err = state
            .downgrade_region_with_retry(&mut ctx)
            .await
            .unwrap_err();
        assert_matches!(err, error::Error::DowngradeLeader { .. });
        // assert_eq!(ctx.volatile_ctx.leader_region_last_entry_id, None);
        // Should remain no change.
        assert_eq!(
            ctx.volatile_ctx.leader_region_lease_deadline.unwrap(),
            expected_deadline
        )
    }

    #[tokio::test]
    async fn test_next_upgrade_candidate_state() {
        let mut state = Box::<DowngradeLeaderRegion>::default();
        let persistent_context = new_persistent_context();
        let from_peer_id = persistent_context.from_peer.id;

        let mut env = TestingEnv::new();
        let mut ctx = env.context_factory().new_context(persistent_context);
        prepare_table_metadata(&ctx, HashMap::default()).await;
        let mailbox_ctx = env.mailbox_context();
        let mailbox = mailbox_ctx.mailbox().clone();

        let (tx, rx) = tokio::sync::mpsc::channel(1);

        mailbox_ctx
            .insert_heartbeat_response_receiver(Channel::Datanode(from_peer_id), tx)
            .await;

        send_mock_reply(mailbox, rx, |id| {
            Ok(new_downgrade_region_reply(id, Some(1), true, None))
        });

        let timer = Instant::now();
        let procedure_ctx = new_procedure_context();
        let (next, _) = state.next(&mut ctx, &procedure_ctx).await.unwrap();
        let elapsed = timer.elapsed().as_secs();
        let region_lease = default_distributed_time_constants().region_lease.as_secs();
        assert!(elapsed < region_lease / 2);
        assert_eq!(
            ctx.volatile_ctx
                .leader_region_last_entry_ids
                .get(&RegionId::new(0, 0))
                .cloned(),
            Some(1)
        );
        assert!(ctx.volatile_ctx.leader_region_lease_deadline.is_none());

        let _ = next
            .as_any()
            .downcast_ref::<UpgradeCandidateRegion>()
            .unwrap();
    }

    #[tokio::test]
    async fn test_next_waits_for_lease_deadline_if_region_not_found() {
        let mut state = Box::new(DowngradeLeaderRegion {
            optimistic_retry: 3,
            retry_initial_interval: Duration::from_millis(100),
        });
        let persistent_context = new_persistent_context();
        let from_peer_id = persistent_context.from_peer.id;

        let mut env = TestingEnv::new();
        let mut ctx = env.context_factory().new_context(persistent_context);
        prepare_table_metadata(&ctx, HashMap::default()).await;
        let mailbox_ctx = env.mailbox_context();
        let mailbox = mailbox_ctx.mailbox().clone();

        let (tx, rx) = tokio::sync::mpsc::channel(1);

        mailbox_ctx
            .insert_heartbeat_response_receiver(Channel::Datanode(from_peer_id), tx)
            .await;

        let attempts = Arc::new(AtomicUsize::new(0));
        let attempts_moved = attempts.clone();
        let missing_region_id = RegionId::new(1024, 1);
        let downgraded_region_id = RegionId::new(1024, 2);
        send_mock_reply(mailbox, rx, move |id| {
            attempts_moved.fetch_add(1, Ordering::Relaxed);
            let replies = vec![
                DowngradeRegionReply {
                    region_id: missing_region_id,
                    last_entry_id: None,
                    metadata_last_entry_id: None,
                    exists: false,
                    error: None,
                    has_skip_wal_writes: false,
                },
                DowngradeRegionReply {
                    region_id: downgraded_region_id,
                    last_entry_id: Some(1),
                    metadata_last_entry_id: Some(2),
                    exists: true,
                    error: None,
                    has_skip_wal_writes: false,
                },
            ];
            Ok(new_downgrade_regions_reply(id, replies))
        });

        ctx.volatile_ctx
            .set_leader_region_lease_deadline(Duration::from_secs(1));
        let expected_deadline = ctx.volatile_ctx.leader_region_lease_deadline.unwrap();
        let procedure_ctx = new_procedure_context();
        let (next, _) = state.next(&mut ctx, &procedure_ctx).await.unwrap();

        assert!(Instant::now() >= expected_deadline);
        assert_eq!(attempts.load(Ordering::Relaxed), state.optimistic_retry);
        assert_eq!(
            ctx.volatile_ctx.leader_region_lease_deadline,
            Some(expected_deadline)
        );
        assert_eq!(
            ctx.volatile_ctx.leader_region_last_entry_ids,
            HashMap::from([(downgraded_region_id, 1)])
        );
        assert_eq!(
            ctx.volatile_ctx.leader_region_metadata_last_entry_ids,
            HashMap::from([(downgraded_region_id, 2)])
        );
        let _ = next
            .as_any()
            .downcast_ref::<UpgradeCandidateRegion>()
            .unwrap();
    }

    #[tokio::test]
    async fn test_downgrade_region_procedure_exceeded_deadline() {
        let mut state = Box::<UpgradeCandidateRegion>::default();
        state.retry_initial_interval = Duration::from_millis(100);
        let persistent_context = new_persistent_context();
        let to_peer_id = persistent_context.to_peer.id;

        let mut env = TestingEnv::new();
        let mut ctx = env.context_factory().new_context(persistent_context);
        let mailbox_ctx = env.mailbox_context();
        let mailbox = mailbox_ctx.mailbox().clone();
        ctx.volatile_ctx.metrics.operations_elapsed =
            ctx.persistent_ctx.timeout + Duration::from_secs(1);

        let (tx, rx) = tokio::sync::mpsc::channel(1);
        mailbox_ctx
            .insert_heartbeat_response_receiver(Channel::Datanode(to_peer_id), tx)
            .await;

        send_mock_reply(mailbox, rx, |id| {
            Ok(new_downgrade_region_reply(id, None, true, None))
        });
        let procedure_ctx = new_procedure_context();
        let (next, _) = state.next(&mut ctx, &procedure_ctx).await.unwrap();
        let update_metadata = next.as_any().downcast_ref::<UpdateMetadata>().unwrap();
        assert_matches!(update_metadata, UpdateMetadata::Rollback);
    }

    /// A leader that holds rows that are not in its WAL keeps the region: the procedure rolls the
    /// whole batch back at once instead of retrying or taking the region over, whatever an
    /// earlier reply of the batch says.
    #[tokio::test]
    async fn test_next_rolls_back_if_leader_holds_skip_wal_writes() {
        for error in [
            None,
            Some(InstructionError::legacy_internal_retryable("flush failed")),
        ] {
            let mut state = Box::<DowngradeLeaderRegion>::default();
            let region_ids = vec![RegionId::new(1024, 1), RegionId::new(1024, 2)];
            let persistent_context = PersistentContext::new(
                vec![("greptime".into(), "public".into())],
                Peer::empty(1),
                Peer::empty(2),
                region_ids.clone(),
                Duration::from_millis(1000),
                RegionMigrationTriggerReason::Unknown,
            );
            let from_peer_id = persistent_context.from_peer.id;

            let mut env = TestingEnv::new();
            let mut ctx = env.context_factory().new_context(persistent_context);
            prepare_table_metadata(&ctx, HashMap::default()).await;
            let procedure_ctx = new_procedure_context();
            UpdateMetadata::Downgrade
                .downgrade_leader_region(&mut ctx, &procedure_ctx.provider)
                .await
                .unwrap();
            let table_metadata_manager = env.table_metadata_manager().clone();
            let leader_states = || async {
                let table_route = table_metadata_manager
                    .table_route_manager()
                    .table_route_storage()
                    .get(1024)
                    .await
                    .unwrap()
                    .unwrap();
                table_route
                    .region_routes()
                    .unwrap()
                    .iter()
                    .map(|route| (route.region.id, route.leader_state))
                    .collect::<Vec<_>>()
            };
            assert_eq!(
                region_ids
                    .iter()
                    .map(|region_id| (*region_id, Some(LeaderState::Downgrading)))
                    .collect::<Vec<_>>(),
                leader_states().await
            );
            let mailbox_ctx = env.mailbox_context();
            let mailbox = mailbox_ctx.mailbox().clone();
            let (tx, rx) = tokio::sync::mpsc::channel(1);
            mailbox_ctx
                .insert_heartbeat_response_receiver(Channel::Datanode(from_peer_id), tx)
                .await;

            let attempts = Arc::new(AtomicUsize::new(0));
            let attempts_moved = attempts.clone();
            send_mock_reply(mailbox, rx, move |id| {
                attempts_moved.fetch_add(1, Ordering::Relaxed);
                let unflagged = DowngradeRegionReply {
                    region_id: RegionId::new(1024, 1),
                    last_entry_id: error.is_none().then_some(1),
                    exists: true,
                    error: error.clone(),
                    ..Default::default()
                };
                // A follower reports the flag with its last entry id, a failed flush with its error.
                let flagged = DowngradeRegionReply {
                    region_id: RegionId::new(1024, 2),
                    last_entry_id: error.is_none().then_some(1),
                    exists: true,
                    error: error.clone(),
                    has_skip_wal_writes: true,
                    ..Default::default()
                };
                Ok(new_downgrade_regions_reply(id, vec![unflagged, flagged]))
            });

            let (mut next, _) = state.next(&mut ctx, &procedure_ctx).await.unwrap();
            let update_metadata = next.as_any().downcast_ref::<UpdateMetadata>().unwrap();
            assert_matches!(update_metadata, UpdateMetadata::Rollback);
            assert_eq!(attempts.load(Ordering::Relaxed), 1);
            assert!(ctx.volatile_ctx.leader_region_last_entry_ids.is_empty());
            let (mut abort, _) = next.next(&mut ctx, &procedure_ctx).await.unwrap();
            assert_eq!(
                region_ids
                    .iter()
                    .map(|region_id| (*region_id, None))
                    .collect::<Vec<_>>(),
                leader_states().await
            );
            let error = abort.next(&mut ctx, &procedure_ctx).await.unwrap_err();
            assert!(
                error.to_string().contains("cannot recover from the WAL"),
                "{error}"
            );
        }
    }

    /// A last downgrade attempt that gets no reply until its mailbox expiry uses up the procedure's
    /// time sends the migration through the slow path to the candidate upgrade, which then rolls
    /// the migration back without sending the candidate anything and aborts as a failed upgrade.
    #[tokio::test]
    async fn test_downgrade_that_uses_up_the_deadline_rolls_back_without_upgrade() {
        let mut state = Box::new(DowngradeLeaderRegion {
            optimistic_retry: 3,
            retry_initial_interval: Duration::from_millis(10),
        });
        let persistent_context = new_persistent_context();
        let from_peer_id = persistent_context.from_peer.id;
        let to_peer_id = persistent_context.to_peer.id;

        let mut env = TestingEnv::new();
        let mut ctx = env.context_factory().new_context(persistent_context);
        prepare_table_metadata(&ctx, HashMap::default()).await;
        let mailbox_ctx = env.mailbox_context();
        let mailbox = mailbox_ctx.mailbox().clone();
        let (tx, mut rx) = tokio::sync::mpsc::channel(4);
        mailbox_ctx
            .insert_heartbeat_response_receiver(Channel::Datanode(from_peer_id), tx)
            .await;
        let (candidate_tx, mut candidate_rx) = tokio::sync::mpsc::channel(4);
        mailbox_ctx
            .insert_heartbeat_response_receiver(Channel::Datanode(to_peer_id), candidate_tx)
            .await;
        // The slow path waits for the leader's lease no longer than the procedure's time.
        ctx.volatile_ctx
            .set_leader_region_lease_deadline(ctx.persistent_ctx.timeout);

        let procedure_ctx = new_procedure_context();
        let mut fast_replies = 0;
        let (mut next, status) = {
            let mut downgrade = std::pin::pin!(state.next(&mut ctx, &procedure_ctx));
            loop {
                tokio::select! {
                    result = &mut downgrade => break result.unwrap(),
                    Some(Ok(resp)) = rx.recv(), if fast_replies < 2 => {
                        let id = resp.mailbox_message.unwrap().id;
                        let reply = new_downgrade_region_reply(id, None, true, Some("retry".into()));
                        mailbox.on_recv(id, Ok(reply)).await.unwrap();
                        fast_replies += 1;
                    }
                }
            }
        };
        assert_eq!(2, fast_replies);
        // The third request stayed in the leader's queue until its mailbox deadline expired.
        assert_matches!(rx.try_recv(), Ok(Ok(_)));
        assert_matches!(rx.try_recv(), Err(TryRecvError::Empty));
        assert_matches!(status, Status::Executing { persist: false, .. });
        assert!(ctx.next_operation_timeout().is_none());
        assert!(next.as_any().is::<UpgradeCandidateRegion>());

        let (mut next, _) = next.next(&mut ctx, &procedure_ctx).await.unwrap();
        let update_metadata = next.as_any().downcast_ref::<UpdateMetadata>().unwrap();
        assert_matches!(update_metadata, UpdateMetadata::Rollback);
        assert_matches!(candidate_rx.try_recv(), Err(TryRecvError::Empty));
        let (mut abort, _) = next.next(&mut ctx, &procedure_ctx).await.unwrap();
        let error = abort.next(&mut ctx, &procedure_ctx).await.unwrap_err();
        assert_matches!(
            error,
            Error::MigrationAbort { reason, .. } if reason == "Failed to upgrade the candidate region."
        );
    }
}
