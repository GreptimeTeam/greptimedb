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
use std::collections::HashMap;
use std::time::{Duration, Instant};

use api::v1::meta::MailboxMessage;
use common_meta::instruction::{
    EnterStagingRegionReply, EnterStagingRegionsReply, Instruction, InstructionReply,
    StagingPartitionDirective,
};
use common_meta::peer::Peer;
use common_procedure::{Context as ProcedureContext, Status};
use common_telemetry::info;
use common_telemetry::tracing_context::TracingContext;
use futures::future::{join_all, try_join_all};
use serde::{Deserialize, Serialize};
use snafu::{OptionExt, ResultExt, ensure};
use store_api::region_engine::SplitPhase;
use store_api::region_request::RegionFlushReason;
use store_api::storage::RegionId;

use crate::error::{self, Error, Result};
use crate::handler::HeartbeatMailbox;
use crate::procedure::repartition::group::apply_staging_manifest::ApplyStagingManifest;
use crate::procedure::repartition::group::remap_manifest::RemapManifest;
use crate::procedure::repartition::group::utils::{
    HandleMultipleResult, group_region_routes_by_peer, handle_multiple_results,
};
use crate::procedure::repartition::group::{Context, GroupId, GroupPrepareResult, State};
use crate::procedure::repartition::plan::TargetRegionDescriptor;
use crate::procedure::utils::{self, ErrorStrategy, instruction_error_result};
use crate::service::mailbox::{Channel, MailboxRef};

#[derive(Debug, Serialize, Deserialize)]
pub struct EnterStagingRegion;

#[async_trait::async_trait]
#[typetag::serde]
impl State for EnterStagingRegion {
    async fn next(
        &mut self,
        ctx: &mut Context,
        _procedure_ctx: &ProcedureContext,
    ) -> Result<(Box<dyn State>, Status)> {
        {
            let timer = Instant::now();
            self.flush_pending_deallocate_regions(ctx).await?;
            ctx.update_flush_pending_deallocate_regions_elapsed(timer.elapsed());
        }

        if ctx.persistent_ctx.is_private_split() {
            self.prepare_base(ctx).await?;
        }
        let timer = Instant::now();
        self.enter_staging_regions(ctx).await?;
        ctx.update_enter_staging_region_elapsed(timer.elapsed());

        Ok((Box::new(RemapManifest), Status::executing(true)))
    }

    fn as_any(&self) -> &dyn Any {
        self
    }
}

impl EnterStagingRegion {
    fn build_enter_staging_instructions(
        group_id: GroupId,
        prepare_result: &GroupPrepareResult,
        targets: &[TargetRegionDescriptor],
        pending_deallocate_region_ids: &[RegionId],
    ) -> Result<HashMap<Peer, Vec<common_meta::instruction::EnterStagingRegion>>> {
        let target_partition_expr_by_region = targets
            .iter()
            .map(|target| {
                Ok((
                    target.region_id,
                    target
                        .partition_expr
                        .as_json_str()
                        .context(error::SerializePartitionExprSnafu)?,
                ))
            })
            .collect::<Result<HashMap<_, _>>>()?;
        // Safety: `leader_peer` is set for all region routes, checked in `repartition_start`.
        let target_region_routes_by_peer = if targets.is_empty() {
            HashMap::new()
        } else {
            group_region_routes_by_peer(&prepare_result.target_routes)
        };
        let mut instructions = HashMap::with_capacity(target_region_routes_by_peer.len());
        for (peer, region_ids) in target_region_routes_by_peer {
            let enter_staging_regions = region_ids
                .into_iter()
                .map(|region_id| common_meta::instruction::EnterStagingRegion {
                    region_id,
                    // Safety: the target_routes is constructed from the targets, so the region_id is always present in the map.
                    partition_directive: StagingPartitionDirective::UpdatePartitionExpr(
                        target_partition_expr_by_region[&region_id].clone(),
                    ),
                })
                .collect();
            instructions.insert(peer.clone(), enter_staging_regions);
        }
        // For pending deallocate regions, set the partition rule to RejectAllWrites.
        for region_id in pending_deallocate_region_ids {
            let peer = prepare_result
                .source_routes
                .iter()
                .find(|route| route.region.id == *region_id)
                .map(|route| route.leader_peer.as_ref().unwrap())
                .context(error::RepartitionSourceRegionMissingSnafu {
                    group_id,
                    region_id: *region_id,
                })?;
            instructions
                .entry(peer.clone())
                .or_insert_with(Vec::new)
                .push(common_meta::instruction::EnterStagingRegion {
                    region_id: *region_id,
                    partition_directive: StagingPartitionDirective::RejectAllWrites,
                });
        }

        Ok(instructions)
    }

    async fn prepare_base(&self, ctx: &mut Context) -> Result<()> {
        RemapManifest::remap(ctx, Some(SplitPhase::Base)).await?;
        ApplyStagingManifest.apply_staging_manifests(ctx).await
    }

    async fn enter_staging_regions(&self, ctx: &mut Context) -> Result<()> {
        let table_id = ctx.persistent_ctx.table_id;
        let group_id = ctx.persistent_ctx.group_id;
        // Safety: the group prepare result is set in the RepartitionStart state.
        let prepare_result = ctx.persistent_ctx.group_prepare_result.as_ref().unwrap();
        // Private targets already reject writes and contain their final expression.
        // Only the retiring source needs an EnterStaging RPC, after the base import.
        let targets: &[TargetRegionDescriptor] = if ctx.persistent_ctx.is_private_split() {
            &[]
        } else {
            &ctx.persistent_ctx.targets
        };
        let instructions = Self::build_enter_staging_instructions(
            group_id,
            prepare_result,
            targets,
            &ctx.persistent_ctx.pending_deallocate_region_ids,
        )?;
        let target_region_count = targets.len();
        let peer_count = instructions.len();
        let operation_timeout =
            ctx.next_operation_timeout()
                .context(error::ExceededDeadlineSnafu {
                    operation: "Enter staging regions",
                })?;
        let (peers, tasks): (Vec<_>, Vec<_>) = instructions
            .iter()
            .map(|(peer, enter_staging_regions)| {
                (
                    peer,
                    Self::enter_staging_region(
                        &ctx.mailbox,
                        &ctx.server_addr,
                        peer,
                        enter_staging_regions,
                        operation_timeout,
                    ),
                )
            })
            .unzip();
        info!(
            "Sent enter staging regions instructions, table_id: {}, group_id: {}, peers: {}, target_regions: {}",
            table_id, group_id, peer_count, target_region_count
        );

        let format_err_msg = |idx: usize, error: &Error| {
            let peer = peers[idx];
            format!(
                "Failed to enter staging regions on datanode {:?}, error: {:?}",
                peer, error
            )
        };
        // Waits for all tasks to complete.
        let results = join_all(tasks).await;
        let result = handle_multiple_results(&results);
        match result {
            HandleMultipleResult::AllSuccessful => {
                ctx.volatile_ctx.use_remap_staging_blob =
                    results.iter().all(|result| matches!(result, Ok(true)));
                Ok(())
            }
            HandleMultipleResult::AllRetryable(retryable_errors) => error::RetryLaterSnafu {
                reason: format!(
                    "All retryable errors during entering staging regions for repartition table {}, group id {}: {:?}",
                    table_id, group_id,
                    retryable_errors
                        .iter()
                        .map(|(idx, error)| format_err_msg(*idx, error))
                        .collect::<Vec<_>>()
                        .join(",")
                ),
            }
            .fail(),
            HandleMultipleResult::AllNonRetryable(non_retryable_errors) => error::UnexpectedSnafu {
                violated: format!(
                    "All non retryable errors during entering staging regions for repartition table {}, group id {}: {:?}",
                    table_id, group_id,
                    non_retryable_errors
                        .iter()
                        .map(|(idx, error)| format_err_msg(*idx, error))
                        .collect::<Vec<_>>()
                        .join(",")
                ),
            }
            .fail(),
            HandleMultipleResult::PartialRetryable {
                retryable_errors,
                non_retryable_errors,
            } => error::UnexpectedSnafu {
                violated: format!(
                    "Partial retryable errors during entering staging regions for repartition table {}, group id {}: {:?}, non retryable errors: {:?}",
                    table_id, group_id,
                    retryable_errors
                        .iter()
                        .map(|(idx, error)| format_err_msg(*idx, error))
                        .collect::<Vec<_>>()
                        .join(","),
                    non_retryable_errors
                        .iter()
                        .map(|(idx, error)| format_err_msg(*idx, error))
                        .collect::<Vec<_>>()
                        .join(","),
                ),
            }
            .fail(),
        }
    }

    /// Enter staging region on a datanode.
    ///
    /// Retry:
    /// - Pusher is not found.
    /// - Mailbox timeout.
    ///
    /// Abort(non-retry):
    /// - Unexpected instruction reply.
    /// - Exceeded deadline of enter staging regions instruction.
    /// - Target region doesn't exist on the datanode.
    async fn enter_staging_region(
        mailbox: &MailboxRef,
        server_addr: &str,
        peer: &Peer,
        enter_staging_regions: &[common_meta::instruction::EnterStagingRegion],
        timeout: Duration,
    ) -> Result<bool> {
        let ch = Channel::Datanode(peer.id);
        let instruction = Instruction::EnterStagingRegions(enter_staging_regions.to_vec());
        let tracing_ctx = TracingContext::from_current_span();
        let message = MailboxMessage::json_message(
            &format!(
                "Enter staging regions: {:?}",
                enter_staging_regions
                    .iter()
                    .map(|r| r.region_id)
                    .collect::<Vec<_>>()
            ),
            &format!("Metasrv@{}", server_addr),
            &format!("Datanode-{}@{}", peer.id, peer.addr),
            common_time::util::current_time_millis(),
            &instruction,
            Some(tracing_ctx.to_w3c()),
        )
        .with_context(|_| error::SerializeToJsonSnafu {
            input: instruction.to_string(),
        })?;
        let now = Instant::now();
        let receiver = mailbox.send(&ch, message, timeout).await;

        let receiver = match receiver {
            Ok(receiver) => receiver,
            Err(error::Error::PusherNotFound { .. }) => error::RetryLaterSnafu {
                reason: format!(
                    "Pusher not found for enter staging regions on datanode {:?}, elapsed: {:?}",
                    peer,
                    now.elapsed()
                ),
            }
            .fail()?,
            Err(err) => {
                return Err(err);
            }
        };

        match receiver.await {
            Ok(msg) => {
                let reply = HeartbeatMailbox::json_reply(&msg)?;
                let elapsed = now.elapsed();
                let InstructionReply::EnterStagingRegions(EnterStagingRegionsReply {
                    replies,
                    supports_remap_staging_blob,
                }) = reply
                else {
                    return error::UnexpectedInstructionReplySnafu {
                        mailbox_message: msg.to_string(),
                        reason: "expect enter staging regions reply",
                    }
                    .fail();
                };
                let total = replies.len();
                let (mut ready, mut not_ready, mut with_error) = (0, 0, 0);
                for reply in replies {
                    if reply.error.is_some() {
                        with_error += 1;
                    } else if reply.ready {
                        ready += 1;
                    } else {
                        not_ready += 1;
                    }
                    Self::handle_enter_staging_region_reply(&reply, &now, peer)?;
                }
                info!(
                    "Received enter staging regions reply, peer: {:?}, total_regions: {}, ready: {}, not_ready: {}, with_error: {}, elapsed: {:?}",
                    peer, total, ready, not_ready, with_error, elapsed
                );

                Ok(supports_remap_staging_blob)
            },
            Err(error::Error::MailboxChannelClosed {..})=> error::RetryLaterSnafu {
                reason: format!(
                    "Mailbox closed when sending enter staging regions to datanode {:?}, elapsed: {:?}",
                    peer,
                    now.elapsed()
                ),
            }.fail()?,
            Err(error::Error::MailboxTimeout { .. }) => {
                let reason = format!(
                    "Mailbox received timeout for enter staging regions on datanode {:?}, elapsed: {:?}",
                    peer,
                    now.elapsed()
                );
                error::RetryLaterSnafu { reason }.fail()
            }
            Err(err) => Err(err),
        }
    }

    fn handle_enter_staging_region_reply(
        EnterStagingRegionReply {
            region_id,
            ready,
            exists,
            error,
        }: &EnterStagingRegionReply,
        now: &Instant,
        peer: &Peer,
    ) -> Result<()> {
        ensure!(
            exists,
            error::UnexpectedSnafu {
                violated: format!(
                    "Region {} doesn't exist on datanode {:?}, elapsed: {:?}",
                    region_id,
                    peer,
                    now.elapsed()
                )
            }
        );

        if let Some(error) = error {
            return instruction_error_result(
                error,
                format!(
                    "Failed to enter staging region {} on datanode {:?}, error: {:?}, elapsed: {:?}",
                    region_id,
                    peer,
                    error,
                    now.elapsed()
                ),
            );
        }

        ensure!(
            ready,
            error::RetryLaterSnafu {
                reason: format!(
                    "Region {} is still entering staging state on datanode {:?}, elapsed: {:?}",
                    region_id,
                    peer,
                    now.elapsed()
                ),
            }
        );

        Ok(())
    }

    async fn flush_pending_deallocate_regions(&self, ctx: &mut Context) -> Result<()> {
        let pending_deallocate_region_ids = &ctx.persistent_ctx.pending_deallocate_region_ids;
        if pending_deallocate_region_ids.is_empty() {
            return Ok(());
        }

        let table_id = ctx.persistent_ctx.table_id;
        let group_id = ctx.persistent_ctx.group_id;
        let operation_timeout =
            ctx.next_operation_timeout()
                .context(error::ExceededDeadlineSnafu {
                    operation: "Flush pending deallocate regions",
                })?;
        let result = &ctx.persistent_ctx.group_prepare_result.as_ref().unwrap();
        let source_routes = result
            .source_routes
            .iter()
            .filter(|route| pending_deallocate_region_ids.contains(&route.region.id))
            .cloned()
            .collect::<Vec<_>>();
        let peer_region_ids_map = group_region_routes_by_peer(&source_routes);
        info!(
            "Flushing pending deallocate regions, table_id: {}, group_id: {}, peer_region_ids_map: {:?}",
            table_id, group_id, peer_region_ids_map
        );
        let now = Instant::now();
        let tasks = peer_region_ids_map
            .iter()
            .map(|(peer, region_ids)| {
                utils::flush_region(
                    &ctx.mailbox,
                    &ctx.server_addr,
                    region_ids,
                    peer,
                    operation_timeout,
                    ErrorStrategy::Retry,
                    Some(RegionFlushReason::Repartition),
                )
            })
            .collect::<Vec<_>>();

        try_join_all(tasks).await?;
        info!(
            "Flushed pending deallocate regions: {:?}, table_id: {}, group_id: {}, elapsed: {:?}",
            source_routes
                .iter()
                .map(|route| route.region.id)
                .collect::<Vec<_>>(),
            table_id,
            group_id,
            now.elapsed()
        );

        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use std::assert_matches;
    use std::time::Duration;

    use common_meta::instruction::StagingPartitionDirective;
    use common_meta::peer::Peer;
    use common_meta::rpc::router::{Region, RegionRoute};
    use store_api::storage::RegionId;
    use uuid::Uuid;

    use crate::error::{self, Error};
    use crate::procedure::repartition::group::GroupPrepareResult;
    use crate::procedure::repartition::group::enter_staging_region::EnterStagingRegion;
    use crate::procedure::repartition::plan::TargetRegionDescriptor;
    use crate::procedure::repartition::test_util::{
        TestingEnv, new_persistent_context, range_expr,
    };
    use crate::procedure::test_util::{
        new_close_region_reply, new_enter_staging_region_reply, send_mock_reply,
    };
    use crate::service::mailbox::Channel;

    #[test]
    fn test_build_enter_staging_instructions() {
        let table_id = 1024;
        let prepare_result = GroupPrepareResult {
            source_routes: vec![RegionRoute {
                region: Region {
                    id: RegionId::new(table_id, 1),
                    ..Default::default()
                },
                leader_peer: Some(Peer::empty(1)),
                ..Default::default()
            }],
            target_routes: vec![
                RegionRoute {
                    region: Region {
                        id: RegionId::new(table_id, 1),
                        ..Default::default()
                    },
                    leader_peer: Some(Peer::empty(1)),
                    ..Default::default()
                },
                RegionRoute {
                    region: Region {
                        id: RegionId::new(table_id, 2),
                        ..Default::default()
                    },
                    leader_peer: Some(Peer::empty(2)),
                    ..Default::default()
                },
            ],
            central_region: RegionId::new(table_id, 1),
            central_region_datanode: Peer::empty(1),
        };
        let targets = test_targets();
        let instructions = EnterStagingRegion::build_enter_staging_instructions(
            Uuid::new_v4(),
            &prepare_result,
            &targets,
            &[],
        )
        .unwrap();

        assert_eq!(instructions.len(), 2);
        let instruction_1 = instructions.get(&Peer::empty(1)).unwrap().clone();
        assert_eq!(
            instruction_1,
            vec![common_meta::instruction::EnterStagingRegion {
                region_id: RegionId::new(table_id, 1),
                partition_directive: StagingPartitionDirective::UpdatePartitionExpr(
                    range_expr("x", 0, 10).as_json_str().unwrap(),
                ),
            }]
        );
        let instruction_2 = instructions.get(&Peer::empty(2)).unwrap().clone();
        assert_eq!(
            instruction_2,
            vec![common_meta::instruction::EnterStagingRegion {
                region_id: RegionId::new(table_id, 2),
                partition_directive: StagingPartitionDirective::UpdatePartitionExpr(
                    range_expr("x", 10, 20).as_json_str().unwrap(),
                ),
            }]
        );
    }

    #[tokio::test]
    async fn test_datanode_is_unreachable() {
        let env = TestingEnv::new();
        let server_addr = "localhost";
        let peer = Peer::empty(1);
        let enter_staging_regions = vec![common_meta::instruction::EnterStagingRegion {
            region_id: RegionId::new(1024, 1),
            partition_directive: StagingPartitionDirective::UpdatePartitionExpr(
                range_expr("x", 0, 10).as_json_str().unwrap(),
            ),
        }];
        let timeout = Duration::from_secs(10);

        let err = EnterStagingRegion::enter_staging_region(
            env.mailbox_ctx.mailbox(),
            server_addr,
            &peer,
            &enter_staging_regions,
            timeout,
        )
        .await
        .unwrap_err();

        assert_matches!(err, Error::RetryLater { .. });
        assert!(err.is_retryable());
    }

    #[tokio::test]
    async fn test_enter_staging_region_exceeded_deadline() {
        let mut env = TestingEnv::new();
        let (tx, rx) = tokio::sync::mpsc::channel(1);
        env.mailbox_ctx
            .insert_heartbeat_response_receiver(Channel::Datanode(1), tx)
            .await;
        let server_addr = "localhost";
        let peer = Peer::empty(1);
        let enter_staging_regions = vec![common_meta::instruction::EnterStagingRegion {
            region_id: RegionId::new(1024, 1),
            partition_directive: StagingPartitionDirective::UpdatePartitionExpr(
                range_expr("x", 0, 10).as_json_str().unwrap(),
            ),
        }];
        let timeout = Duration::from_secs(10);

        // Sends a timeout error.
        send_mock_reply(env.mailbox_ctx.mailbox().clone(), rx, |id| {
            Err(error::MailboxTimeoutSnafu { id }.build())
        });

        let err = EnterStagingRegion::enter_staging_region(
            env.mailbox_ctx.mailbox(),
            server_addr,
            &peer,
            &enter_staging_regions,
            timeout,
        )
        .await
        .unwrap_err();
        assert_matches!(err, Error::RetryLater { .. });
        assert!(err.is_retryable());
    }

    #[tokio::test]
    async fn test_unexpected_instruction_reply() {
        let mut env = TestingEnv::new();
        let (tx, rx) = tokio::sync::mpsc::channel(1);

        let server_addr = "localhost";
        let peer = Peer::empty(1);
        let enter_staging_regions = vec![common_meta::instruction::EnterStagingRegion {
            region_id: RegionId::new(1024, 1),
            partition_directive: StagingPartitionDirective::UpdatePartitionExpr(
                range_expr("x", 0, 10).as_json_str().unwrap(),
            ),
        }];
        let timeout = Duration::from_secs(10);

        env.mailbox_ctx
            .insert_heartbeat_response_receiver(Channel::Datanode(1), tx)
            .await;
        // Sends an incorrect reply.
        send_mock_reply(env.mailbox_ctx.mailbox().clone(), rx, |id| {
            Ok(new_close_region_reply(id))
        });

        let err = EnterStagingRegion::enter_staging_region(
            env.mailbox_ctx.mailbox(),
            server_addr,
            &peer,
            &enter_staging_regions,
            timeout,
        )
        .await
        .unwrap_err();
        assert_matches!(err, Error::UnexpectedInstructionReply { .. });
        assert!(!err.is_retryable());
    }

    #[tokio::test]
    async fn test_enter_staging_region_failed_to_enter_staging_state() {
        let mut env = TestingEnv::new();
        let (tx, rx) = tokio::sync::mpsc::channel(1);
        env.mailbox_ctx
            .insert_heartbeat_response_receiver(Channel::Datanode(1), tx)
            .await;
        let server_addr = "localhost";
        let peer = Peer::empty(1);
        let enter_staging_regions = vec![common_meta::instruction::EnterStagingRegion {
            region_id: RegionId::new(1024, 1),
            partition_directive: StagingPartitionDirective::UpdatePartitionExpr(
                range_expr("x", 0, 10).as_json_str().unwrap(),
            ),
        }];
        let timeout = Duration::from_secs(10);

        // Sends a failed reply.
        send_mock_reply(env.mailbox_ctx.mailbox().clone(), rx, |id| {
            Ok(new_enter_staging_region_reply(
                id,
                RegionId::new(1024, 1),
                false,
                true,
                Some("test mocked".to_string()),
            ))
        });

        let err = EnterStagingRegion::enter_staging_region(
            env.mailbox_ctx.mailbox(),
            server_addr,
            &peer,
            &enter_staging_regions,
            timeout,
        )
        .await
        .unwrap_err();
        assert_matches!(err, Error::RetryLater { .. });
        assert!(err.is_retryable());

        let (tx, rx) = tokio::sync::mpsc::channel(1);
        env.mailbox_ctx
            .insert_heartbeat_response_receiver(Channel::Datanode(1), tx)
            .await;
        // Region doesn't exist on the datanode.
        send_mock_reply(env.mailbox_ctx.mailbox().clone(), rx, |id| {
            Ok(new_enter_staging_region_reply(
                id,
                RegionId::new(1024, 1),
                false,
                false,
                None,
            ))
        });

        let err = EnterStagingRegion::enter_staging_region(
            env.mailbox_ctx.mailbox(),
            server_addr,
            &peer,
            &enter_staging_regions,
            timeout,
        )
        .await
        .unwrap_err();
        assert_matches!(err, Error::Unexpected { .. });
        assert!(!err.is_retryable());
    }

    fn test_prepare_result(table_id: u32) -> GroupPrepareResult {
        GroupPrepareResult {
            source_routes: vec![],
            target_routes: vec![
                RegionRoute {
                    region: Region {
                        id: RegionId::new(table_id, 1),
                        ..Default::default()
                    },
                    leader_peer: Some(Peer::empty(1)),
                    ..Default::default()
                },
                RegionRoute {
                    region: Region {
                        id: RegionId::new(table_id, 2),
                        ..Default::default()
                    },
                    leader_peer: Some(Peer::empty(2)),
                    ..Default::default()
                },
            ],
            central_region: RegionId::new(table_id, 1),
            central_region_datanode: Peer::empty(1),
        }
    }

    fn test_targets() -> Vec<TargetRegionDescriptor> {
        vec![
            TargetRegionDescriptor {
                region_id: RegionId::new(1024, 1),
                partition_expr: range_expr("x", 0, 10),
            },
            TargetRegionDescriptor {
                region_id: RegionId::new(1024, 2),
                partition_expr: range_expr("x", 10, 20),
            },
        ]
    }

    #[tokio::test]
    async fn test_negotiate_remap_staging_blob_support() {
        assert_remap_staging_blob_support(true).await;
        assert_remap_staging_blob_support(false).await;
    }

    async fn assert_remap_staging_blob_support(all_supported: bool) {
        let mut env = TestingEnv::new();
        let table_id = 1024;
        let targets = test_targets();
        let mut persistent_context = new_persistent_context(table_id, vec![], targets);
        persistent_context.group_prepare_result = Some(test_prepare_result(table_id));

        let (tx, rx) = tokio::sync::mpsc::channel(1);
        env.mailbox_ctx
            .insert_heartbeat_response_receiver(Channel::Datanode(1), tx)
            .await;
        send_mock_reply(env.mailbox_ctx.mailbox().clone(), rx, move |id| {
            let mut reply =
                new_enter_staging_region_reply(id, RegionId::new(1024, 1), true, true, None);
            if !all_supported {
                let legacy = concat!(
                    r#"{"type":"enter_staging_regions","replies":["#,
                    r#"{"region_id":4398046511105,"ready":true,"exists":true,"error":null}]}"#,
                );
                reply.payload = Some(api::v1::meta::mailbox_message::Payload::Json(legacy.into()));
            }
            Ok(reply)
        });
        let (tx, rx) = tokio::sync::mpsc::channel(1);
        env.mailbox_ctx
            .insert_heartbeat_response_receiver(Channel::Datanode(2), tx)
            .await;
        send_mock_reply(env.mailbox_ctx.mailbox().clone(), rx, |id| {
            Ok(new_enter_staging_region_reply(
                id,
                RegionId::new(1024, 2),
                true,
                true,
                None,
            ))
        });
        let mut ctx = env.create_context(persistent_context);
        EnterStagingRegion
            .enter_staging_regions(&mut ctx)
            .await
            .unwrap();
        assert_eq!(ctx.volatile_ctx.use_remap_staging_blob, all_supported);
    }

    #[tokio::test]
    async fn test_enter_staging_region_retryable() {
        let env = TestingEnv::new();
        let table_id = 1024;
        let targets = test_targets();
        let mut persistent_context = new_persistent_context(table_id, vec![], targets);
        persistent_context.group_prepare_result = Some(test_prepare_result(table_id));
        let mut ctx = env.create_context(persistent_context);
        let err = EnterStagingRegion
            .enter_staging_regions(&mut ctx)
            .await
            .unwrap_err();
        assert_matches!(err, Error::RetryLater { .. });
        assert!(err.is_retryable());
    }

    #[tokio::test]
    async fn test_enter_staging_regions_non_retryable() {
        let mut env = TestingEnv::new();
        let table_id = 1024;
        let targets = test_targets();
        let mut persistent_context = new_persistent_context(table_id, vec![], targets);
        persistent_context.group_prepare_result = Some(test_prepare_result(table_id));
        let (tx, rx) = tokio::sync::mpsc::channel(1);
        env.mailbox_ctx
            .insert_heartbeat_response_receiver(Channel::Datanode(1), tx)
            .await;
        // Sends an incorrect reply.
        send_mock_reply(env.mailbox_ctx.mailbox().clone(), rx, |id| {
            Ok(new_close_region_reply(id))
        });

        let mut ctx = env.create_context(persistent_context.clone());
        // Datanode 1 returns unexpected reply.
        // Datanode 2 is unreachable.
        let err = EnterStagingRegion
            .enter_staging_regions(&mut ctx)
            .await
            .unwrap_err();
        assert_matches!(err, Error::Unexpected { .. });
        assert!(!err.is_retryable());

        let (tx, rx) = tokio::sync::mpsc::channel(1);
        env.mailbox_ctx
            .insert_heartbeat_response_receiver(Channel::Datanode(2), tx)
            .await;
        // Sends an incorrect reply.
        send_mock_reply(env.mailbox_ctx.mailbox().clone(), rx, |id| {
            Ok(new_close_region_reply(id))
        });
        let mut ctx = env.create_context(persistent_context);
        // Datanode 1 returns unexpected reply.
        // Datanode 2 returns unexpected reply.
        let err = EnterStagingRegion
            .enter_staging_regions(&mut ctx)
            .await
            .unwrap_err();
        assert_matches!(err, Error::Unexpected { .. });
        assert!(!err.is_retryable());
    }
}
