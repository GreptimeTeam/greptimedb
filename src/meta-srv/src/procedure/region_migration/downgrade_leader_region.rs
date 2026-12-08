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
use tokio::time::{Instant, sleep, sleep_until};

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
            Err(
                err @ (error::Error::LeaderHoldsSkipWalWrites { .. }
                | error::Error::LeaderWriteFenceUnconfirmed { .. }),
            ) => {
                warn!(err; "Rolling back the migration of regions {:?}", ctx.persistent_ctx.region_ids);
                // The leader keeps the region, since the candidate would miss rows the leader
                // holds outside the WAL or may still accept.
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
    /// - [LeaderWriteFenceUnconfirmed](error::Error::LeaderWriteFenceUnconfirmed), no reply
    ///   carries the `has_skip_wal_writes` flag and one carries the `write_fence_unconfirmed`
    ///   flag, whatever the other replies say.
    ///
    /// Abort:
    /// - The Datanode replies with a non-retryable error, unless a reply of the batch carries the
    ///   `write_fence_unconfirmed` flag.
    /// - [PusherNotFound](error::Error::PusherNotFound), The datanode is unreachable, unless an
    ///   earlier attempt of the step was refused; see `downgrade_region_with_retry`.
    /// - [PushMessage](error::Error::PushMessage), The receiver is dropped, unless an earlier
    ///   attempt of the step was refused; see `downgrade_region_with_retry`.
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
                let refused_region_id = replies
                    .iter()
                    .find(|reply| reply.write_fence_unconfirmed)
                    .map(|reply| reply.region_id);
                let mut result = Ok(());
                for reply in replies {
                    let handled = self.handle_downgrade_region_reply(ctx, &reply, &now);
                    // Without a refusal in the batch, the first failure in reply order decides
                    // the retry; later replies are still handled so that their last entry ids
                    // are recorded.
                    if result.is_ok() {
                        result = handled;
                    }
                }
                if let Some(region_id) = refused_region_id {
                    return error::LeaderWriteFenceUnconfirmedSnafu {
                        region_id,
                        peer_id: ctx.persistent_ctx.from_peer.id,
                    }
                    .fail();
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
    /// Refused (the leader may still accept writes):
    /// - Retries without counting towards `optimistic_retry` until the leader region lease
    ///   deadline as it stands when this method starts; a missing deadline has passed.
    /// - Once an attempt is refused, a later attempt that ends in NextSequence, PusherNotFound,
    ///   PushMessage or MailboxChannelClosed is refused too; a mailbox timeout is still retried as
    ///   usual. The operation budget check comes first.
    ///
    /// Abort:
    /// - ExceededDeadline
    /// - LeaderHoldsSkipWalWrites
    /// - LeaderWriteFenceUnconfirmed, once at least `optimistic_retry` attempts were made and an
    ///   attempt that started at or after the lease deadline was refused.
    async fn downgrade_region_with_retry(&self, ctx: &mut Context) -> Result<()> {
        let mut retry = 0;
        let mut attempts = 0;
        let lease_deadline = ctx
            .volatile_ctx
            .leader_region_lease_deadline
            .unwrap_or_else(Instant::now);
        let mut refused_region_id = None;

        loop {
            let timer = Instant::now();
            if let Err(err) = self.downgrade_region(ctx).await {
                ctx.update_operations_elapsed(timer);
                attempts += 1;
                let refused = match &err {
                    error::Error::LeaderWriteFenceUnconfirmed { region_id, .. } => Some(*region_id),
                    error::Error::PusherNotFound { .. }
                    | error::Error::PushMessage { .. }
                    | error::Error::MailboxChannelClosed { .. }
                    | error::Error::NextSequence { .. } => refused_region_id,
                    _ => None,
                };
                if refused.is_none() {
                    retry += 1;
                }
                // Throws the error immediately if the procedure exceeded the deadline.
                if matches!(err, error::Error::ExceededDeadline { .. }) {
                    error!(err; "Failed to downgrade region leader, regions: {:?}, exceeded deadline", ctx.persistent_ctx.region_ids);
                    return Err(err);
                } else if matches!(err, error::Error::LeaderHoldsSkipWalWrites { .. }) {
                    return Err(err);
                } else if let Some(region_id) = refused {
                    refused_region_id = refused;
                    // A used-up operation budget ends the step with ExceededDeadline before the
                    // refusal is reported.
                    ctx.next_operation_timeout()
                        .context(error::ExceededDeadlineSnafu {
                            operation: "Downgrade region",
                        })?;
                    if attempts >= self.optimistic_retry && timer >= lease_deadline {
                        error!(err; "Failed to downgrade region leader, regions: {:?}, refused past the lease deadline", ctx.persistent_ctx.region_ids);
                        return error::LeaderWriteFenceUnconfirmedSnafu {
                            region_id,
                            peer_id: ctx.persistent_ctx.from_peer.id,
                        }
                        .fail();
                    }
                    warn!(err; "Failed to downgrade region leader, regions: {:?}, refused, retry later", ctx.persistent_ctx.region_ids);
                    // An attempt started before the lease deadline sleeps no later than it.
                    let wake = Instant::now() + self.retry_initial_interval;
                    sleep_until(if timer < lease_deadline {
                        wake.min(lease_deadline)
                    } else {
                        wake
                    })
                    .await;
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

    use common_error::ext::{ErrorExt, RetryHint};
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
        MockHeartbeatReceiver, new_close_region_reply, new_downgrade_region_reply,
        new_downgrade_regions_reply, send_mock_reply,
    };
    use crate::service::mailbox::MailboxRef;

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
            write_fence_unconfirmed: false,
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
            write_fence_unconfirmed: false,
        };
        let downgraded = DowngradeRegionReply {
            region_id: RegionId::new(1024, 3),
            last_entry_id: Some(1),
            metadata_last_entry_id: None,
            exists: true,
            error: None,
            has_skip_wal_writes: false,
            write_fence_unconfirmed: false,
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
                    write_fence_unconfirmed: false,
                },
                DowngradeRegionReply {
                    region_id: downgraded_region_id,
                    last_entry_id: Some(1),
                    metadata_last_entry_id: Some(2),
                    exists: true,
                    error: None,
                    has_skip_wal_writes: false,
                    write_fence_unconfirmed: false,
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

    /// Returns a context for [new_persistent_context], and the mailbox and the leader's end of its
    /// channel.
    async fn new_context_with_leader(
        env: &mut TestingEnv,
    ) -> (Context, MailboxRef, MockHeartbeatReceiver) {
        let persistent_context = new_persistent_context();
        let from_peer_id = persistent_context.from_peer.id;
        let ctx = env.context_factory().new_context(persistent_context);
        let mailbox_ctx = env.mailbox_context();
        let (tx, rx) = tokio::sync::mpsc::channel(1);
        mailbox_ctx
            .insert_heartbeat_response_receiver(Channel::Datanode(from_peer_id), tx)
            .await;
        (ctx, mailbox_ctx.mailbox().clone(), rx)
    }

    /// Returns a context whose leader answers attempt `n` (from 0) with `replies(n)`, and the
    /// count of attempts the leader answered.
    async fn new_context_with_replies(
        env: &mut TestingEnv,
        replies: impl Fn(usize) -> Result<Vec<DowngradeRegionReply>> + Send + 'static,
    ) -> (Context, Arc<AtomicUsize>) {
        let (ctx, mailbox, rx) = new_context_with_leader(env).await;
        let attempts = Arc::new(AtomicUsize::new(0));
        let attempts_moved = attempts.clone();
        send_mock_reply(mailbox, rx, move |id| {
            let replies = replies(attempts_moved.fetch_add(1, Ordering::Relaxed))?;
            Ok(new_downgrade_regions_reply(id, replies))
        });
        (ctx, attempts)
    }

    /// The errors of an attempt that ends before the leader's reply is observed.
    fn unreachable_errors() -> [fn() -> Error; 4] {
        [
            || error::PusherNotFoundSnafu { pusher_id: "1" }.build(),
            || error::PushMessageSnafu { err_msg: "closed" }.build(),
            || {
                error::MailboxChannelClosedSnafu {
                    channel: Channel::Datanode(1),
                }
                .build()
            },
            || {
                let kv_error = common_meta::error::UnexpectedSnafu { err_msg: "kv" }.build();
                Err::<(), _>(kv_error)
                    .context(error::NextSequenceSnafu)
                    .unwrap_err()
            },
        ]
    }

    /// The reply of a leader that an ALTER keeps in Altering.
    fn new_refused_reply(region_id: RegionId) -> DowngradeRegionReply {
        DowngradeRegionReply {
            region_id,
            exists: true,
            error: Some(InstructionError::new(
                StatusCode::RegionNotReady,
                format!(
                    "Region {region_id} is in Leader(Altering) state, expect: Leader(Writable)"
                ),
                RetryHint::Retryable,
            )),
            write_fence_unconfirmed: true,
            ..Default::default()
        }
    }

    fn new_downgraded_reply(region_id: RegionId) -> DowngradeRegionReply {
        DowngradeRegionReply {
            region_id,
            last_entry_id: Some(1),
            exists: true,
            ..Default::default()
        }
    }

    /// Refusals that end before the lease deadline neither roll the migration back nor use up
    /// the retries of other retryable failures.
    #[tokio::test(start_paused = true)]
    async fn test_next_downgrades_if_refusals_end_before_lease_deadline() {
        let mut state = Box::new(DowngradeLeaderRegion {
            retry_initial_interval: Duration::from_millis(100),
            ..Default::default()
        });
        let mut env = TestingEnv::new();
        let region_id = RegionId::new(1024, 1);
        let (mut ctx, attempts) = new_context_with_replies(&mut env, move |attempt| {
            Ok(match attempt {
                0..4 => vec![new_refused_reply(region_id)],
                4 => vec![DowngradeRegionReply {
                    write_fence_unconfirmed: false,
                    ..new_refused_reply(region_id)
                }],
                _ => vec![new_downgraded_reply(region_id)],
            })
        })
        .await;
        ctx.volatile_ctx
            .set_leader_region_lease_deadline(Duration::from_secs(1));

        let (next, _) = state
            .next(&mut ctx, &new_procedure_context())
            .await
            .unwrap();

        assert!(next.as_any().is::<UpgradeCandidateRegion>());
        assert_eq!(attempts.load(Ordering::Relaxed), 6);
        assert_eq!(
            ctx.volatile_ctx.leader_region_last_entry_ids,
            HashMap::from([(region_id, 1)])
        );
    }

    /// A leader that refuses the downgrade until its lease deadline keeps the region: the
    /// migration rolls back without upgrading the candidate. Once the leader refused, every later
    /// attempt that cannot reach it is refused too.
    #[tokio::test(start_paused = true)]
    async fn test_next_rolls_back_if_refused_until_lease_deadline() {
        for unreachable in [None].into_iter().chain(unreachable_errors().map(Some)) {
            let case =
                unreachable.map_or("no unreachable attempt".to_string(), |e| e().to_string());
            let mut state = Box::new(DowngradeLeaderRegion {
                retry_initial_interval: Duration::from_millis(300),
                ..Default::default()
            });
            let mut env = TestingEnv::new();
            let region_id = RegionId::new(1024, 1);
            let (mut ctx, attempts) = new_context_with_replies(&mut env, move |attempt| {
                if let Some(unreachable) = unreachable.filter(|_| attempt > 0) {
                    return Err(unreachable());
                }
                Ok(vec![new_refused_reply(region_id)])
            })
            .await;
            prepare_table_metadata(&ctx, HashMap::default()).await;
            ctx.volatile_ctx
                .set_leader_region_lease_deadline(Duration::from_secs(1));
            let lease_deadline = ctx.volatile_ctx.leader_region_lease_deadline.unwrap();

            let procedure_ctx = new_procedure_context();
            let (mut next, _) = state.next(&mut ctx, &procedure_ctx).await.expect(&case);

            // Attempts at 0, 300, 600 and 900 ms, and the last one at the deadline, not 300 ms
            // after the one before it.
            let past_deadline = Instant::now()
                .checked_duration_since(lease_deadline)
                .expect(&case);
            assert!(
                past_deadline <= Duration::from_millis(1),
                "{case}: {past_deadline:?}"
            );
            assert_eq!(attempts.load(Ordering::Relaxed), 5, "{case}");

            let update_metadata = next.as_any().downcast_ref::<UpdateMetadata>().expect(&case);
            assert_matches!(update_metadata, UpdateMetadata::Rollback, "{case}");
            assert!(ctx.volatile_ctx.metrics.operations_elapsed < ctx.persistent_ctx.timeout / 10);
            let (mut abort, _) = next.next(&mut ctx, &procedure_ctx).await.unwrap();
            let error = abort.next(&mut ctx, &procedure_ctx).await.unwrap_err();
            assert!(
                error
                    .to_string()
                    .contains("did not confirm that it stopped accepting writes"),
                "{case}: {error}"
            );
        }
    }

    /// A refused attempt that started before the lease deadline and ended after it is followed
    /// by one more attempt, which downgrades the leader as usual.
    #[tokio::test(start_paused = true)]
    async fn test_downgrade_region_with_retry_attempts_again_after_lease_deadline() {
        let state = DowngradeLeaderRegion {
            retry_initial_interval: Duration::from_millis(100),
            ..Default::default()
        };
        let mut env = TestingEnv::new();
        let region_id = RegionId::new(1024, 1);
        let (mut ctx, mailbox, mut rx) = new_context_with_leader(&mut env).await;
        ctx.persistent_ctx.timeout = Duration::from_secs(10);
        ctx.volatile_ctx
            .set_leader_region_lease_deadline(Duration::from_secs(1));
        let lease_deadline = ctx.volatile_ctx.leader_region_lease_deadline.unwrap();
        // Answers in the test's runtime, so the late reply advances paused time.
        let leader = tokio::spawn(async move {
            let mut late_reply_at = None;
            for attempt in 0..4 {
                let id = rx
                    .recv()
                    .await
                    .unwrap()
                    .unwrap()
                    .mailbox_message
                    .unwrap()
                    .id;
                let reply = match attempt {
                    0 | 1 => new_refused_reply(region_id),
                    2 => {
                        sleep_until(lease_deadline + Duration::from_millis(500)).await;
                        new_refused_reply(region_id)
                    }
                    _ => {
                        // The next attempt follows the late refusal without a retry interval.
                        assert_eq!(late_reply_at, Some(Instant::now()));
                        new_downgraded_reply(region_id)
                    }
                };
                let reply = new_downgrade_regions_reply(id, vec![reply]);
                mailbox.on_recv(id, Ok(reply)).await.unwrap();
                late_reply_at = (attempt == 2).then(Instant::now);
            }
        });

        state.downgrade_region_with_retry(&mut ctx).await.unwrap();

        leader.await.unwrap();
        assert_eq!(
            ctx.volatile_ctx.leader_region_last_entry_ids,
            HashMap::from([(region_id, 1)])
        );
    }

    /// A refused attempt that uses up the operation budget ends the step at the budget check, not
    /// with the refusal.
    #[tokio::test(start_paused = true)]
    async fn test_downgrade_region_with_retry_checks_budget_after_refusal() {
        // Before the lease deadline, and once the minimum attempts are made after it.
        for (optimistic_retry, lease) in [(3, Some(Duration::from_secs(10))), (1, None)] {
            let state = DowngradeLeaderRegion {
                optimistic_retry,
                ..Default::default()
            };
            let mut env = TestingEnv::new();
            let region_id = RegionId::new(1024, 1);
            let (mut ctx, mailbox, mut rx) = new_context_with_leader(&mut env).await;
            if let Some(lease) = lease {
                ctx.volatile_ctx.set_leader_region_lease_deadline(lease);
            }
            let timeout = ctx.persistent_ctx.timeout;
            // Answers in the test's runtime, so the slow refusal advances paused time.
            tokio::spawn(async move {
                let id = rx
                    .recv()
                    .await
                    .unwrap()
                    .unwrap()
                    .mailbox_message
                    .unwrap()
                    .id;
                sleep(timeout + Duration::from_millis(1)).await;
                let reply = new_downgrade_regions_reply(id, vec![new_refused_reply(region_id)]);
                mailbox.on_recv(id, Ok(reply)).await.unwrap();
            });

            let start = Instant::now();
            let err = state
                .downgrade_region_with_retry(&mut ctx)
                .await
                .unwrap_err();

            assert_matches!(err, Error::ExceededDeadline { .. });
            assert!(start.elapsed() < timeout + Duration::from_millis(100));
        }
    }

    /// Ordinary retryable failures between refusals still use up `optimistic_retry`, and the
    /// step then takes the slow path as before.
    #[tokio::test(start_paused = true)]
    async fn test_downgrade_region_with_retry_counts_ordinary_failures_between_refusals() {
        let state = DowngradeLeaderRegion {
            retry_initial_interval: Duration::from_millis(100),
            ..Default::default()
        };
        let mut env = TestingEnv::new();
        let region_id = RegionId::new(1024, 1);
        let (mut ctx, attempts) = new_context_with_replies(&mut env, move |attempt| {
            Ok(vec![match attempt {
                0 | 2 | 4 => DowngradeRegionReply {
                    write_fence_unconfirmed: false,
                    ..new_refused_reply(region_id)
                },
                1 | 3 => new_refused_reply(region_id),
                _ => new_downgraded_reply(region_id),
            }])
        })
        .await;
        ctx.volatile_ctx
            .set_leader_region_lease_deadline(Duration::from_secs(10));

        let err = state
            .downgrade_region_with_retry(&mut ctx)
            .await
            .unwrap_err();

        assert_matches!(err, Error::DowngradeLeader { .. });
        assert_eq!(attempts.load(Ordering::Relaxed), 5);
    }

    /// In a batch without skip-WAL rows, any reply that says the region may still accept writes
    /// refuses the attempt, whatever the other replies say, and the downgraded regions of the
    /// batch still record their last entry ids.
    #[tokio::test]
    async fn test_downgrade_region_refused_by_any_reply_of_batch() {
        let missing = DowngradeRegionReply {
            region_id: RegionId::new(1024, 1),
            ..Default::default()
        };
        let failed = DowngradeRegionReply {
            region_id: RegionId::new(1024, 1),
            exists: true,
            error: Some(InstructionError::new(
                StatusCode::Internal,
                "non retryable mocked",
                RetryHint::NonRetryable,
            )),
            ..Default::default()
        };
        // The flag decides even when the engine's error is not retryable.
        let refused = DowngradeRegionReply {
            error: failed.error.clone(),
            ..new_refused_reply(RegionId::new(1024, 2))
        };
        let refused_without_error = DowngradeRegionReply {
            error: None,
            last_entry_id: Some(3),
            metadata_last_entry_id: Some(4),
            ..refused.clone()
        };
        let downgraded = DowngradeRegionReply {
            metadata_last_entry_id: Some(2),
            ..new_downgraded_reply(RegionId::new(1024, 3))
        };
        let refused_region_id = refused.region_id;
        for (replies, last_entry_ids, metadata_last_entry_ids) in [
            (vec![missing, refused, downgraded.clone()], vec![], vec![]),
            (
                vec![failed, refused_without_error, downgraded.clone()],
                vec![(refused_region_id, 3)],
                vec![(refused_region_id, 4)],
            ),
        ] {
            let state = DowngradeLeaderRegion::default();
            let mut env = TestingEnv::new();
            let (mut ctx, _) =
                new_context_with_replies(&mut env, move |_| Ok(replies.clone())).await;
            ctx.persistent_ctx.region_ids = (1..=3).map(|n| RegionId::new(1024, n)).collect();

            let err = state.downgrade_region(&mut ctx).await.unwrap_err();

            assert_matches!(
                err,
                Error::LeaderWriteFenceUnconfirmed { region_id, .. }
                    if region_id == RegionId::new(1024, 2)
            );
            let entry_ids = |ids: Vec<(RegionId, u64)>, downgraded_id| {
                HashMap::from_iter(
                    ids.into_iter()
                        .chain([(downgraded.region_id, downgraded_id)]),
                )
            };
            assert_eq!(
                ctx.volatile_ctx.leader_region_last_entry_ids,
                entry_ids(last_entry_ids, 1)
            );
            assert_eq!(
                ctx.volatile_ctx.leader_region_metadata_last_entry_ids,
                entry_ids(metadata_last_entry_ids, 2)
            );
        }
    }

    /// Without a lease deadline, a leader that refused once is given up on after
    /// `optimistic_retry` attempts of any kind, an ordinary failure in between does not forget
    /// the refusal, and an attempt that then cannot reach the leader is refused. Before any
    /// refusal, an attempt that ends in one of `unreachable_errors` still takes the slow path.
    #[tokio::test(start_paused = true)]
    async fn test_downgrade_region_with_retry_without_lease_deadline() {
        let state = DowngradeLeaderRegion::default();
        let mut env = TestingEnv::new();
        let region_id = RegionId::new(1024, 1);
        // Only the second region of the batch refuses.
        let refused_region_id = RegionId::new(1024, 2);
        let (mut ctx, attempts) =
            new_context_with_replies(&mut env, move |attempt| match attempt {
                1 => Ok([region_id, refused_region_id]
                    .map(|region_id| DowngradeRegionReply {
                        write_fence_unconfirmed: false,
                        ..new_refused_reply(region_id)
                    })
                    .to_vec()),
                2 => error::PushMessageSnafu { err_msg: "closed" }.fail(),
                _ => Ok(vec![
                    new_downgraded_reply(region_id),
                    new_refused_reply(refused_region_id),
                ]),
            })
            .await;
        ctx.persistent_ctx.region_ids = vec![region_id, refused_region_id];
        assert!(ctx.volatile_ctx.leader_region_lease_deadline.is_none());

        let err = state
            .downgrade_region_with_retry(&mut ctx)
            .await
            .unwrap_err();

        assert_eq!(StatusCode::RegionNotReady, err.status_code());
        assert!(!err.is_retryable());
        assert_matches!(
            err,
            Error::LeaderWriteFenceUnconfirmed { region_id, peer_id: 1, .. }
                if region_id == refused_region_id
        );
        assert_eq!(attempts.load(Ordering::Relaxed), state.optimistic_retry);

        for unreachable in unreachable_errors() {
            let case = unreachable();
            let mut env = TestingEnv::new();
            let (mut ctx, attempts) =
                new_context_with_replies(&mut env, move |_| Err(unreachable())).await;
            let err = state
                .downgrade_region_with_retry(&mut ctx)
                .await
                .unwrap_err();
            if matches!(case, Error::PusherNotFound { .. }) {
                assert_matches!(err, Error::PusherNotFound { .. }, "{case}");
            } else {
                assert_matches!(err, Error::DowngradeLeader { .. }, "{case}");
            }
            assert_eq!(attempts.load(Ordering::Relaxed), 1, "{case}");
        }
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
        // A follower, a failed flush, a refused change to DowngradingLeader, and a refusal of
        // the other region of the batch; each row says which of the two regions refuses.
        let flush_failed = || Some(InstructionError::legacy_internal_retryable("flush failed"));
        let altering = || Some(InstructionError::legacy_internal_retryable("altering"));
        for (error, unflagged_refuses, flagged_refuses) in [
            (None, false, false),
            (flush_failed(), false, false),
            (altering(), true, true),
            (flush_failed(), true, false),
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
                    // A refusing region reports its failed change to DowngradingLeader.
                    error: if unflagged_refuses {
                        altering()
                    } else {
                        error.clone()
                    },
                    write_fence_unconfirmed: unflagged_refuses,
                    ..Default::default()
                };
                // A follower reports the flag with its last entry id, a failed flush with its error.
                // The flag decides even when the batch also says the region may accept writes.
                let flagged = DowngradeRegionReply {
                    region_id: RegionId::new(1024, 2),
                    last_entry_id: error.is_none().then_some(1),
                    exists: true,
                    error: error.clone(),
                    has_skip_wal_writes: true,
                    write_fence_unconfirmed: flagged_refuses,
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
            optimistic_retry: 1,
            ..Default::default()
        });
        let persistent_context = new_persistent_context();
        let from_peer_id = persistent_context.from_peer.id;
        let to_peer_id = persistent_context.to_peer.id;

        let mut env = TestingEnv::new();
        let mut ctx = env.context_factory().new_context(persistent_context);
        prepare_table_metadata(&ctx, HashMap::default()).await;
        let mailbox_ctx = env.mailbox_context();
        let (tx, mut rx) = tokio::sync::mpsc::channel(4);
        mailbox_ctx
            .insert_heartbeat_response_receiver(Channel::Datanode(from_peer_id), tx)
            .await;
        let (candidate_tx, mut candidate_rx) = tokio::sync::mpsc::channel(4);
        mailbox_ctx
            .insert_heartbeat_response_receiver(Channel::Datanode(to_peer_id), candidate_tx)
            .await;
        // The lease ends with the procedure's time, so once the mailbox expiry ends the only
        // attempt the test does not wait for the lease.
        ctx.volatile_ctx
            .set_leader_region_lease_deadline(ctx.persistent_ctx.timeout);

        let procedure_ctx = new_procedure_context();
        let (mut next, status) = state.next(&mut ctx, &procedure_ctx).await.unwrap();
        // The only request stayed in the leader's queue until its mailbox deadline expired.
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
