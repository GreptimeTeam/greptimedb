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
use std::collections::HashSet;
use std::time::Duration;

use api::v1::meta::MailboxMessage;
use common_meta::RegionIdent;
use common_meta::instruction::{
    Instruction, InstructionReply, OpenRegion, OpenRegionReason, SimpleReply,
};
use common_meta::key::datanode_table::RegionInfo;
use common_procedure::{Context as ProcedureContext, Status};
use common_telemetry::info;
use common_telemetry::tracing_context::TracingContext;
use futures::future::join_all;
use serde::{Deserialize, Serialize};
use snafu::{OptionExt, ResultExt, ensure};
use store_api::metric_engine_consts::METRIC_ENGINE_NAME;
use store_api::region_request::RegionRequirements;
use store_api::storage::RegionId;
use tokio::time::Instant;

use crate::error::{self, Result};
use crate::handler::HeartbeatMailbox;
use crate::procedure::region_migration::flush_leader_region::PreFlushRegion;
use crate::procedure::region_migration::{Context, RegionMigrationTriggerReason, State, utils};
use crate::procedure::utils::{
    MetadataCompactionLease, MetadataCompactionPause, instruction_error_result,
};
use crate::service::mailbox::Channel;

#[derive(Debug, Serialize, Deserialize)]
pub struct OpenCandidateRegion;

#[async_trait::async_trait]
#[typetag::serde]
impl State for OpenCandidateRegion {
    async fn next(
        &mut self,
        ctx: &mut Context,
        procedure_ctx: &ProcedureContext,
    ) -> Result<(Box<dyn State>, Status)> {
        let trigger_reason = ctx.trigger_reason(procedure_ctx.event_context.as_ref());
        let instruction = self
            .build_open_region_instruction(ctx, trigger_reason)
            .await?;
        let now = Instant::now();
        let result = self.open_candidate_region(ctx, instruction, now).await;
        ctx.update_operations_elapsed(now);
        ctx.update_open_candidate_region_elapsed(now);
        if result.as_ref().err().is_none_or(|err| err.is_retryable())
            && ctx.next_operation_timeout().is_none()
        {
            return error::ExceededDeadlineSnafu {
                operation: "Open candidate region",
            }
            .fail();
        }
        result?;

        Ok((Box::new(PreFlushRegion), Status::executing(false)))
    }

    fn as_any(&self) -> &dyn Any {
        self
    }
}

impl OpenCandidateRegion {
    /// Builds open region instructions
    ///
    /// Abort(non-retry):
    /// - Datanode Table is not found.
    async fn build_open_region_instruction(
        &self,
        ctx: &mut Context,
        trigger_reason: RegionMigrationTriggerReason,
    ) -> Result<Instruction> {
        let region_ids = ctx.persistent_ctx.region_ids.clone();
        let from_peer_id = ctx.persistent_ctx.from_peer.id;
        let to_peer_id = ctx.persistent_ctx.to_peer.id;
        let reason = match trigger_reason {
            RegionMigrationTriggerReason::Failover => OpenRegionReason::RegionFailover,
            _ => OpenRegionReason::RegionMigration,
        };
        let datanode_table_values = ctx.get_from_peer_datanode_table_values().await?;
        let mut open_regions = Vec::with_capacity(region_ids.len());

        for region_id in region_ids {
            let table_id = region_id.table_id();
            let region_number = region_id.region_number();
            let datanode_table_value = datanode_table_values.get(&table_id).context(
                error::DatanodeTableNotFoundSnafu {
                    table_id,
                    datanode_id: from_peer_id,
                },
            )?;
            let RegionInfo {
                region_storage_path,
                region_options,
                region_wal_options,
                engine,
            } = datanode_table_value.region_info.clone();

            open_regions.push(OpenRegion::new(
                RegionIdent {
                    datanode_id: to_peer_id,
                    table_id,
                    region_number,
                    engine,
                },
                &region_storage_path,
                region_options,
                region_wal_options,
                true,
                Some(reason),
                RegionRequirements::object_storage(),
            ));
        }

        Ok(Instruction::OpenRegions(open_regions))
    }

    /// Opens the candidate region.
    ///
    /// Abort(non-retry):
    /// - The Datanode is unreachable(e.g., Candidate pusher is not found).
    /// - Unexpected instruction reply.
    /// - Another procedure is opening the candidate region.
    /// - The candidate is a follower of one of the migrated regions.
    /// - The table route of a migrated region is not physical.
    /// - The migration budget is exhausted.
    ///
    /// Retry:
    /// - Failed to retrieve the metadata of table.
    /// - The mailbox timed out with migration budget remaining.
    /// - Datanode failed to open the candidate region.
    async fn open_candidate_region(
        &self,
        ctx: &mut Context,
        open_instruction: Instruction,
        start: Instant,
    ) -> Result<()> {
        let pc = &ctx.persistent_ctx;
        let vc = &mut ctx.volatile_ctx;
        let region_ids = &pc.region_ids;
        let candidate = &pc.to_peer;

        let first_attempt = !vc.open_attempted;
        vc.open_attempted = true;
        if vc.opening_region_guards.is_empty() {
            for region_id in region_ids {
                // Registers the opening region.
                let guard = ctx
                    .opening_region_keeper
                    .register_candidate_region(candidate.id, *region_id)
                    .context(error::RegionOperatingRaceSnafu {
                        peer_id: candidate.id,
                        region_id: *region_id,
                    })?;
                vc.opening_region_guards.push(guard);
            }
        }

        let mut downgrading = HashSet::new();
        // A follower can be added on the candidate after the submission checked the routes, so
        // every attempt checks them while it holds the candidate registrations.
        {
            let region_id_set = region_ids.iter().collect::<HashSet<_>>();
            let table_routes = ctx.get_table_route_values().await?;
            for (table_id, table_route) in &table_routes {
                let region_routes = table_route.region_routes().with_context(|_| {
                    error::UnexpectedLogicalRouteTableSnafu {
                        err_msg: format!(
                            "TableRoute({table_id:?}) is a non-physical TableRouteValue."
                        ),
                    }
                })?;
                for region_route in region_routes
                    .iter()
                    .filter(|region_route| region_id_set.contains(&region_route.region.id))
                {
                    if region_route.is_leader_downgrading() {
                        downgrading.insert(region_route.region.id);
                    }
                    ensure!(
                        !utils::has_peer_conflict(region_route, candidate.id),
                        error::MigrationAbortSnafu {
                            reason: format!(
                                "The candidate peer {} is already a follower of region {}",
                                candidate.id, region_route.region.id
                            ),
                        }
                    );
                }
            }
        }

        let tracing_ctx = TracingContext::from_current_span();
        let msg = MailboxMessage::json_message(
            &format!("Open candidate regions: {:?}", region_ids),
            &format!("Metasrv@{}", ctx.server_addr()),
            &format!("Datanode-{}@{}", candidate.id, candidate.addr),
            common_time::util::current_time_millis(),
            &open_instruction,
            Some(tracing_ctx.to_w3c()),
        )
        .with_context(|_| error::SerializeToJsonSnafu {
            input: open_instruction.to_string(),
        })?;

        let operation_timeout =
            ctx.next_operation_timeout()
                .context(error::ExceededDeadlineSnafu {
                    operation: "Open candidate region",
                })?;
        // Route lookup, pause and open all consume the same attempt budget.
        let remaining = || {
            operation_timeout
                .checked_sub(start.elapsed())
                .filter(|remaining| !remaining.is_zero())
                .context(error::ExceededDeadlineSnafu {
                    operation: "Open candidate region",
                })
        };
        let leases =
            Self::pause_metadata_compaction(ctx, open_instruction, &downgrading, remaining()?)
                .await?;

        let ch = Channel::Datanode(candidate.id);
        let now = Instant::now();
        let receiver = ctx.mailbox.send(&ch, msg, remaining()?).await?;

        match receiver.await {
            Ok(msg) => {
                let reply = HeartbeatMailbox::json_reply(&msg)?;
                info!(
                    "Received open region reply: {:?}, region: {:?}, elapsed: {:?}",
                    reply,
                    region_ids,
                    now.elapsed()
                );
                let InstructionReply::OpenRegions(SimpleReply { result, error }) = reply else {
                    return error::UnexpectedInstructionReplySnafu {
                        mailbox_message: msg.to_string(),
                        reason: "expect open region reply",
                    }
                    .fail();
                };

                if result {
                    // After a timeout or recovery, a previous open may still be scanning
                    // metadata. Leave the renewed pauses to expire on the source.
                    if first_attempt {
                        let remaining = operation_timeout.saturating_sub(start.elapsed());
                        join_all(leases.into_iter().map(|lease| {
                            lease.release(&ctx.mailbox, ctx.server_addr(), &pc.from_peer, remaining)
                        }))
                        .await;
                    }
                    Ok(())
                } else if let Some(error) = error {
                    instruction_error_result(
                        &error,
                        format!(
                            "Region {region_ids:?} is not opened by datanode {:?}, error: {error:?}, elapsed: {:?}",
                            candidate,
                            now.elapsed()
                        ),
                    )
                } else {
                    error::UnexpectedSnafu {
                        violated: format!(
                            "Region {region_ids:?} is not opened by datanode {:?}, but error is absent, elapsed: {:?}",
                            candidate,
                            now.elapsed()
                        ),
                    }
                    .fail()
                }
            }
            Err(error::Error::MailboxTimeout { .. }) => {
                let reason = format!(
                    "Mailbox received timeout for open candidate region {region_ids:?} on datanode {:?}, elapsed: {:?}",
                    candidate,
                    now.elapsed()
                );
                error::RetryLaterSnafu { reason }.fail()
            }
            Err(e) => Err(e),
        }
    }

    async fn pause_metadata_compaction(
        ctx: &Context,
        open_instruction: Instruction,
        downgrading: &HashSet<RegionId>,
        remaining: Duration,
    ) -> Result<Vec<MetadataCompactionLease>> {
        let source = &ctx.persistent_ctx.from_peer;
        let Some(regions) = open_instruction.into_open_regions() else {
            return Ok(Vec::new());
        };
        // Dropping a pending receiver on the first error fails the heartbeat
        // carrying its acknowledgement, so the whole batch drains first.
        let pauses = join_all(
            regions
                .iter()
                .filter(|region| {
                    region.reason == Some(OpenRegionReason::RegionMigration)
                        && region.region_ident.engine == METRIC_ENGINE_NAME
                })
                .map(|region| {
                    MetadataCompactionPause::acquire(
                        &ctx.mailbox,
                        ctx.server_addr(),
                        source,
                        region.region_ident.get_region_id(),
                        remaining,
                    )
                }),
        )
        .await
        .into_iter()
        .collect::<Result<Vec<_>>>()?;

        let mut leases = Vec::with_capacity(pauses.len());
        for pause in pauses {
            match pause {
                MetadataCompactionPause::Paused(lease) => leases.push(lease),
                // Only a downgrading route prevents promotion on the next heartbeat.
                MetadataCompactionPause::Follower(id) if downgrading.contains(&id) => {}
                MetadataCompactionPause::Follower(id) => {
                    return error::RetryLaterSnafu {
                        reason: format!("Source {id} is a follower"),
                    }
                    .fail();
                }
            }
        }
        Ok(leases)
    }
}

#[cfg(test)]
mod tests {
    use std::assert_matches;
    use std::collections::{HashMap, HashSet};

    use common_catalog::consts::MITO2_ENGINE;
    use common_error::ext::RetryHint;
    use common_error::status_code::StatusCode;
    use common_meta::DatanodeId;
    use common_meta::instruction::InstructionError;
    use common_meta::key::table_route::TableRouteValue;
    use common_meta::key::test_utils::new_test_table_info;
    use common_meta::peer::Peer;
    use common_meta::rpc::router::{Region, RegionRoute};
    use store_api::region_engine::RegionRole;

    use super::*;
    use crate::error::Error;
    use crate::procedure::region_migration::test_util::{self, TestingEnv, new_procedure_context};
    use crate::procedure::region_migration::{ContextFactory, PersistentContext};
    use crate::procedure::test_util::{
        new_close_region_reply, new_open_region_reply, new_open_region_reply_with_error,
        send_mock_reply,
    };

    fn new_persistent_context() -> PersistentContext {
        test_util::new_persistent_context(1, 2, RegionId::new(1024, 1))
    }

    fn new_mock_open_instruction(datanode_id: DatanodeId, region_id: RegionId) -> Instruction {
        Instruction::OpenRegions(vec![OpenRegion::new(
            RegionIdent {
                datanode_id,
                table_id: region_id.table_id(),
                region_number: region_id.region_number(),
                engine: MITO2_ENGINE.to_string(),
            },
            "/bar/foo/region/",
            Default::default(),
            Default::default(),
            true,
            Some(OpenRegionReason::RegionMigration),
            RegionRequirements::object_storage(),
        )])
    }

    #[tokio::test]
    async fn test_datanode_table_is_not_found_error() {
        let state = OpenCandidateRegion;
        let persistent_context = new_persistent_context();
        let env = TestingEnv::new();
        let mut ctx = env.context_factory().new_context(persistent_context);

        let err = state
            .build_open_region_instruction(&mut ctx, RegionMigrationTriggerReason::Unknown)
            .await
            .unwrap_err();

        assert_matches!(err, Error::DatanodeTableNotFound { .. });
        assert!(!err.is_retryable());
    }

    #[tokio::test]
    async fn test_build_open_region_instruction_reason() {
        let state = OpenCandidateRegion;
        let persistent_context = new_persistent_context();
        let from_peer_id = persistent_context.from_peer.id;
        let region_id = persistent_context.region_ids[0];
        let env = TestingEnv::new();

        let table_info = new_test_table_info(1024);
        let region_routes = vec![RegionRoute {
            region: Region::new_test(region_id),
            leader_peer: Some(Peer::empty(from_peer_id)),
            ..Default::default()
        }];
        env.table_metadata_manager()
            .create_table_metadata(
                table_info,
                TableRouteValue::physical(region_routes),
                HashMap::default(),
            )
            .await
            .unwrap();

        let mut ctx = env
            .context_factory()
            .new_context(persistent_context.clone());
        let instruction = state
            .build_open_region_instruction(&mut ctx, RegionMigrationTriggerReason::Unknown)
            .await
            .unwrap();
        let open_regions = instruction.into_open_regions().unwrap();
        assert_eq!(
            Some(OpenRegionReason::RegionMigration),
            open_regions[0].reason
        );
        assert_eq!(
            RegionRequirements::object_storage(),
            open_regions[0].requirements
        );

        let mut ctx = env.context_factory().new_context(persistent_context);
        let instruction = state
            .build_open_region_instruction(&mut ctx, RegionMigrationTriggerReason::Failover)
            .await
            .unwrap();
        let open_regions = instruction.into_open_regions().unwrap();
        assert_eq!(
            Some(OpenRegionReason::RegionFailover),
            open_regions[0].reason
        );
        assert_eq!(
            RegionRequirements::object_storage(),
            open_regions[0].requirements
        );
    }

    #[tokio::test]
    async fn test_datanode_is_unreachable() {
        let state = OpenCandidateRegion;
        // from_peer: 1
        // to_peer: 2
        let persistent_context = new_persistent_context();
        let region_id = persistent_context.region_ids[0];
        let to_peer_id = persistent_context.to_peer.id;
        let env = TestingEnv::new();
        let mut ctx = env.context_factory().new_context(persistent_context);

        let open_instruction = new_mock_open_instruction(to_peer_id, region_id);
        let err = state
            .open_candidate_region(&mut ctx, open_instruction, Instant::now())
            .await
            .unwrap_err();

        assert_matches!(err, Error::PusherNotFound { .. });
        assert!(!err.is_retryable());
    }

    #[tokio::test]
    async fn test_candidate_region_opening_error() {
        let state = OpenCandidateRegion;
        // from_peer: 1
        // to_peer: 2
        let persistent_context = new_persistent_context();
        let region_id = persistent_context.region_ids[0];
        let to_peer_id = persistent_context.to_peer.id;

        let env = TestingEnv::new();
        let mut ctx = env.context_factory().new_context(persistent_context);
        let opening_region_keeper = env.opening_region_keeper();
        let _guard = opening_region_keeper
            .register_with_role(to_peer_id, region_id, RegionRole::Follower)
            .unwrap();

        let open_instruction = new_mock_open_instruction(to_peer_id, region_id);
        let err = state
            .open_candidate_region(&mut ctx, open_instruction, Instant::now())
            .await
            .unwrap_err();

        assert_matches!(err, Error::RegionOperatingRace { .. });
        assert!(!err.is_retryable());
    }

    #[tokio::test]
    async fn test_candidate_is_follower_error() {
        let state = OpenCandidateRegion;
        let mut persistent_context = new_persistent_context();
        let region_id = persistent_context.region_ids[0];
        let follower_region_id = RegionId::new(1024, 2);
        persistent_context.region_ids.push(follower_region_id);
        let from_peer_id = persistent_context.from_peer.id;
        let to_peer_id = persistent_context.to_peer.id;
        let mut env = TestingEnv::new();
        let mut region_routes = [region_id, follower_region_id]
            .map(|region_id| RegionRoute {
                region: Region::new_test(region_id),
                leader_peer: Some(Peer::empty(from_peer_id)),
                ..Default::default()
            })
            .to_vec();
        env.create_physical_table_metadata(new_test_table_info(1024), region_routes.clone())
            .await;
        let mut ctx = env.context_factory().new_context(persistent_context);
        let mailbox_ctx = env.mailbox_context();
        let mailbox = mailbox_ctx.mailbox().clone();
        let (tx, mut rx) = tokio::sync::mpsc::channel(1);
        mailbox_ctx
            .insert_heartbeat_response_receiver(Channel::Datanode(to_peer_id), tx)
            .await;

        // The first attempt sends the open instruction, which times out.
        let open_instruction = state
            .build_open_region_instruction(&mut ctx, RegionMigrationTriggerReason::Unknown)
            .await
            .unwrap();
        let (result, _) = tokio::join!(
            state.open_candidate_region(&mut ctx, open_instruction, Instant::now()),
            async {
                let response = rx.recv().await.unwrap().unwrap();
                let id = response.mailbox_message.unwrap().id;
                mailbox
                    .on_recv(id, Err(error::MailboxTimeoutSnafu { id }.build()))
                    .await
                    .unwrap();
            }
        );
        assert!(result.unwrap_err().is_retryable());

        // A follower is added on the candidate before the retry, which holds the registrations.
        let current = ctx.get_table_route_value(1024).await.unwrap();
        let region_info = ctx
            .get_from_peer_datanode_table_value(1024)
            .await
            .unwrap()
            .region_info;
        region_routes[1]
            .follower_peers
            .push(Peer::empty(to_peer_id));
        env.table_metadata_manager()
            .update_table_route(
                1024,
                region_info.clone(),
                &current,
                region_routes,
                &region_info.region_options,
                &region_info.region_wal_options,
            )
            .await
            .unwrap();
        assert!(!ctx.volatile_ctx.opening_region_guards.is_empty());
        let open_instruction = state
            .build_open_region_instruction(&mut ctx, RegionMigrationTriggerReason::Unknown)
            .await
            .unwrap();
        let err = state
            .open_candidate_region(&mut ctx, open_instruction, Instant::now())
            .await
            .unwrap_err();
        assert_matches!(err, Error::MigrationAbort { .. });
        assert!(!err.is_retryable());
        assert!(rx.try_recv().is_err());

        // A first attempt, as after a recovery, registers the regions again before it aborts.
        ctx.volatile_ctx.opening_region_guards.clear();
        let open_instruction = state
            .build_open_region_instruction(&mut ctx, RegionMigrationTriggerReason::Unknown)
            .await
            .unwrap();
        let err = state
            .open_candidate_region(&mut ctx, open_instruction, Instant::now())
            .await
            .unwrap_err();
        assert_matches!(err, Error::MigrationAbort { .. });
        assert_eq!(ctx.volatile_ctx.opening_region_guards.len(), 2);
        assert!(rx.try_recv().is_err());
    }

    #[tokio::test]
    async fn test_unexpected_instruction_reply() {
        let state = OpenCandidateRegion;
        // from_peer: 1
        // to_peer: 2
        let persistent_context = new_persistent_context();
        let region_id = persistent_context.region_ids[0];
        let to_peer_id = persistent_context.to_peer.id;

        let mut env = TestingEnv::new();
        let mut ctx = env.context_factory().new_context(persistent_context);
        let mailbox_ctx = env.mailbox_context();
        let mailbox = mailbox_ctx.mailbox().clone();

        let (tx, rx) = tokio::sync::mpsc::channel(1);

        mailbox_ctx
            .insert_heartbeat_response_receiver(Channel::Datanode(to_peer_id), tx)
            .await;

        // Sends an incorrect reply.
        send_mock_reply(mailbox, rx, |id| Ok(new_close_region_reply(id)));

        let open_instruction = new_mock_open_instruction(to_peer_id, region_id);
        let err = state
            .open_candidate_region(&mut ctx, open_instruction, Instant::now())
            .await
            .unwrap_err();

        assert_matches!(err, Error::UnexpectedInstructionReply { .. });
        assert!(!err.is_retryable());
    }

    #[tokio::test]
    async fn test_instruction_exceeded_deadline() {
        let state = OpenCandidateRegion;
        // from_peer: 1
        // to_peer: 2
        let persistent_context = new_persistent_context();
        let region_id = persistent_context.region_ids[0];
        let to_peer_id = persistent_context.to_peer.id;

        let mut env = TestingEnv::new();
        let mut ctx = env.context_factory().new_context(persistent_context);
        let mailbox_ctx = env.mailbox_context();
        let mailbox = mailbox_ctx.mailbox().clone();

        let (tx, rx) = tokio::sync::mpsc::channel(1);

        mailbox_ctx
            .insert_heartbeat_response_receiver(Channel::Datanode(to_peer_id), tx)
            .await;

        // Sends an timeout error.
        send_mock_reply(mailbox, rx, |id| {
            Err(error::MailboxTimeoutSnafu { id }.build())
        });

        let open_instruction = new_mock_open_instruction(to_peer_id, region_id);
        let err = state
            .open_candidate_region(&mut ctx, open_instruction, Instant::now())
            .await
            .unwrap_err();

        assert_matches!(err, Error::RetryLater { .. });
        assert!(err.is_retryable());
    }

    #[tokio::test]
    async fn test_open_candidate_region_failed() {
        let state = OpenCandidateRegion;
        // from_peer: 1
        // to_peer: 2
        let persistent_context = new_persistent_context();
        let region_id = persistent_context.region_ids[0];
        let to_peer_id = persistent_context.to_peer.id;
        let mut env = TestingEnv::new();

        let mut ctx = env.context_factory().new_context(persistent_context);
        let mailbox_ctx = env.mailbox_context();
        let mailbox = mailbox_ctx.mailbox().clone();

        let (tx, rx) = tokio::sync::mpsc::channel(1);

        mailbox_ctx
            .insert_heartbeat_response_receiver(Channel::Datanode(to_peer_id), tx)
            .await;

        send_mock_reply(mailbox, rx, |id| {
            Ok(new_open_region_reply_with_error(
                id,
                false,
                Some(InstructionError {
                    code: StatusCode::StorageUnavailable,
                    message: "test mocked".to_string(),
                    retry_hint: RetryHint::Retryable,
                }),
            ))
        });

        let open_instruction = new_mock_open_instruction(to_peer_id, region_id);
        let err = state
            .open_candidate_region(&mut ctx, open_instruction, Instant::now())
            .await
            .unwrap_err();

        assert_matches!(err, Error::RetryLater { .. });
        assert!(err.is_retryable());
        assert!(format!("{err:?}").contains("test mocked"));
    }

    #[tokio::test]
    async fn test_open_candidate_region_non_retryable_instruction_error() {
        let state = OpenCandidateRegion;
        let persistent_context = new_persistent_context();
        let region_id = persistent_context.region_ids[0];
        let to_peer_id = persistent_context.to_peer.id;
        let mut env = TestingEnv::new();

        let mut ctx = env.context_factory().new_context(persistent_context);
        let mailbox_ctx = env.mailbox_context();
        let mailbox = mailbox_ctx.mailbox().clone();

        let (tx, rx) = tokio::sync::mpsc::channel(1);

        mailbox_ctx
            .insert_heartbeat_response_receiver(Channel::Datanode(to_peer_id), tx)
            .await;

        send_mock_reply(mailbox, rx, |id| {
            Ok(new_open_region_reply_with_error(
                id,
                false,
                Some(InstructionError {
                    code: StatusCode::Internal,
                    message: "non retryable mocked".to_string(),
                    retry_hint: RetryHint::NonRetryable,
                }),
            ))
        });

        let open_instruction = new_mock_open_instruction(to_peer_id, region_id);
        let err = state
            .open_candidate_region(&mut ctx, open_instruction, Instant::now())
            .await
            .unwrap_err();

        assert_matches!(err, Error::Unexpected { .. });
        assert!(!err.is_retryable());
        assert!(format!("{err:?}").contains("non retryable mocked"));
    }

    #[tokio::test]
    async fn test_open_candidate_region_false_without_error_is_unexpected() {
        let state = OpenCandidateRegion;
        let persistent_context = new_persistent_context();
        let region_id = persistent_context.region_ids[0];
        let to_peer_id = persistent_context.to_peer.id;
        let mut env = TestingEnv::new();

        let mut ctx = env.context_factory().new_context(persistent_context);
        let mailbox_ctx = env.mailbox_context();
        let mailbox = mailbox_ctx.mailbox().clone();

        let (tx, rx) = tokio::sync::mpsc::channel(1);

        mailbox_ctx
            .insert_heartbeat_response_receiver(Channel::Datanode(to_peer_id), tx)
            .await;

        send_mock_reply(mailbox, rx, |id| {
            Ok(new_open_region_reply_with_error(id, false, None))
        });

        let open_instruction = new_mock_open_instruction(to_peer_id, region_id);
        let err = state
            .open_candidate_region(&mut ctx, open_instruction, Instant::now())
            .await
            .unwrap_err();

        assert_matches!(err, Error::Unexpected { .. });
        assert!(!err.is_retryable());
    }

    #[tokio::test(start_paused = true)]
    async fn test_metric_open_renews_pause_on_retry_and_releases_on_first_success() {
        use common_meta::instruction::MetadataCompaction;
        use common_meta::rpc::router::LeaderState;

        use crate::procedure::region_migration::tests::recover_procedure;

        for case in [
            "route_deadline",
            "pause_deadline",
            "open_deadline",
            "success",
            "open_timeout",
            "open_error",
            "pause_timeout",
            "rejected",
            "follower",
            "recovered",
            "failover",
        ] {
            let mut env = TestingEnv::new();
            let mut pc = new_persistent_context();
            if matches!(case, "pause_deadline" | "open_deadline") {
                pc.timeout = Duration::from_secs(1);
            }
            let budget = pc.timeout;
            let first = pc.region_ids[0];
            let second = RegionId::new(first.table_id(), 2);
            pc.region_ids.push(second);
            if case == "failover" {
                pc.trigger_reason = RegionMigrationTriggerReason::Failover;
            }
            let mut table = new_test_table_info(first.table_id());
            table.meta.engine = METRIC_ENGINE_NAME.to_string();
            let routes = pc
                .region_ids
                .iter()
                .map(|&id| {
                    let mut route = RegionRoute {
                        region: Region::new_test(id),
                        leader_peer: Some(pc.from_peer.clone()),
                        ..Default::default()
                    };
                    if case == "recovered" && id == first {
                        route.set_leader_state(Some(LeaderState::Downgrading));
                    }
                    route
                })
                .collect();
            env.create_physical_table_metadata(table, routes).await;
            let (source_tx, mut source_rx) = tokio::sync::mpsc::channel(2);
            let (target_tx, mut target_rx) = tokio::sync::mpsc::channel(1);
            let mailbox = env.mailbox_context().mailbox().clone();
            env.mailbox_context()
                .insert_heartbeat_response_receiver(Channel::Datanode(pc.from_peer.id), source_tx)
                .await;
            env.mailbox_context()
                .insert_heartbeat_response_receiver(Channel::Datanode(pc.to_peer.id), target_tx)
                .await;
            let mut ctx = if case == "recovered" {
                recover_procedure(&env, pc).context
            } else {
                env.context_factory().new_context(pc)
            };
            let mut state = OpenCandidateRegion;
            if case == "route_deadline" {
                let instruction = state
                    .build_open_region_instruction(&mut ctx, RegionMigrationTriggerReason::Unknown)
                    .await
                    .unwrap();
                let start = Instant::now();
                tokio::time::advance(budget).await;
                let result = tokio::select! {
                    result = state.open_candidate_region(&mut ctx, instruction, start) => result,
                    _ = source_rx.recv() => panic!("pause sent after the deadline"),
                    _ = target_rx.recv() => panic!("open sent after the deadline"),
                };
                assert_matches!(result, Err(Error::ExceededDeadline { .. }));
                assert!(source_rx.try_recv().is_err());
                assert!(target_rx.try_recv().is_err());
                continue;
            }
            let procedure = new_procedure_context();
            let retry = !matches!(
                case,
                "pause_deadline" | "open_deadline" | "success" | "recovered" | "failover"
            );
            let peers = async {
                for attempt in 0..=usize::from(retry) {
                    let reject_pause =
                        attempt == 0 && matches!(case, "rejected" | "follower" | "pause_timeout");
                    if case != "failover" {
                        let mut pending = HashSet::from([first, second]);
                        for _ in 0..2 {
                            let mut msg = tokio::select! {
                                response = source_rx.recv() => response.unwrap().unwrap().mailbox_message.unwrap(),
                                _ = target_rx.recv() => panic!("candidate opened before the pause"),
                            };
                            let Instruction::MetadataCompaction(MetadataCompaction::Pause {
                                region_id,
                                remaining,
                            }) = HeartbeatMailbox::json_instruction(&msg).unwrap()
                            else {
                                panic!("expected pause")
                            };
                            assert!(pending.remove(&region_id));
                            let elapsed = Duration::from_secs(attempt as u64);
                            assert_eq!(budget - elapsed, remaining, "{case}");
                            if attempt == 0 && region_id == first && retry {
                                tokio::time::advance(Duration::from_secs(1)).await;
                            }
                            assert!(target_rx.try_recv().is_err());
                            if reject_pause && case == "pause_timeout" && region_id == first {
                                mailbox
                                    .on_recv(
                                        msg.id,
                                        error::MailboxTimeoutSnafu { id: msg.id }.fail(),
                                    )
                                    .await
                                    .unwrap();
                                continue;
                            }
                            let follower = attempt == 0
                                && region_id == first
                                && matches!(case, "follower" | "recovered");
                            let reply = SimpleReply {
                                result: !(follower || reject_pause && region_id == first),
                                error: follower.then(|| {
                                    InstructionError::new(
                                        StatusCode::NotLeader,
                                        "source is a follower",
                                        RetryHint::Retryable,
                                    )
                                }),
                            };
                            msg.payload = Some(api::v1::meta::mailbox_message::Payload::Json(
                                serde_json::to_string(&InstructionReply::MetadataCompaction(reply))
                                    .unwrap(),
                            ));
                            mailbox.on_recv(msg.id, Ok(msg)).await.unwrap();
                            if case == "pause_deadline" && pending.is_empty() {
                                tokio::time::advance(budget).await;
                                return;
                            }
                            // Let the first rejection reach the caller before the other ACK.
                            tokio::task::yield_now().await;
                        }
                        if reject_pause {
                            continue;
                        }
                    }
                    let open = target_rx
                        .recv()
                        .await
                        .unwrap()
                        .unwrap()
                        .mailbox_message
                        .unwrap();
                    assert_matches!(HeartbeatMailbox::json_instruction(&open).unwrap(), Instruction::OpenRegions(ref regions) if regions.len() == 2);
                    assert!(source_rx.try_recv().is_err());
                    if case == "success" {
                        tokio::time::advance(Duration::from_secs(2)).await;
                    }
                    let reply = match (case, attempt) {
                        ("open_deadline", 0) => {
                            tokio::time::advance(budget).await;
                            error::MailboxTimeoutSnafu { id: open.id }.fail()
                        }
                        ("open_timeout", 0) => error::MailboxTimeoutSnafu { id: open.id }.fail(),
                        ("open_error", 0) => Ok(new_open_region_reply_with_error(
                            open.id,
                            false,
                            Some(InstructionError::new(
                                StatusCode::StorageUnavailable,
                                "retry open",
                                RetryHint::Retryable,
                            )),
                        )),
                        _ => Ok(new_open_region_reply(open.id, true, None)),
                    };
                    mailbox.on_recv(open.id, reply).await.unwrap();
                }
            };
            let migration = async {
                if retry {
                    assert_matches!(
                        state.next(&mut ctx, &procedure).await,
                        Err(Error::RetryLater { .. })
                    );
                }
                state.next(&mut ctx, &procedure).await
            };
            let (result, ()) = tokio::time::timeout(Duration::from_secs(5), async {
                tokio::join!(biased; migration, peers)
            })
            .await
            .unwrap_or_else(|_| panic!("timed out in {case}"));
            if matches!(case, "pause_deadline" | "open_deadline") {
                assert_matches!(result, Err(Error::ExceededDeadline { .. }));
                assert!(target_rx.try_recv().is_err());
                assert_eq!(None, ctx.next_operation_timeout());
            } else {
                assert!(result.unwrap().0.as_any().is::<PreFlushRegion>());
                let elapsed = if retry {
                    1
                } else if case == "success" {
                    2
                } else {
                    0
                };
                assert_eq!(
                    Some(budget - Duration::from_secs(elapsed)),
                    ctx.next_operation_timeout(),
                    "{case}"
                );
            }
            let mut released = Vec::new();
            while let Ok(response) = source_rx.try_recv() {
                let msg = response.unwrap().mailbox_message.unwrap();
                let Instruction::MetadataCompaction(MetadataCompaction::Release { region_id }) =
                    HeartbeatMailbox::json_instruction(&msg).unwrap()
                else {
                    panic!("expected release")
                };
                released.push(region_id);
            }
            released.sort_unstable();
            let expected = match case {
                "success" => vec![first, second],
                _ => vec![],
            };
            assert_eq!(expected, released, "{case}");
        }
    }

    #[tokio::test]
    async fn test_next_flush_leader_region_state() {
        let mut state = Box::new(OpenCandidateRegion);
        // from_peer: 1
        // to_peer: 2
        let persistent_context = new_persistent_context();
        let from_peer_id = persistent_context.from_peer.id;
        let region_id = persistent_context.region_ids[0];
        let to_peer_id = persistent_context.to_peer.id;
        let mut env = TestingEnv::new();

        // Prepares table
        let table_info = new_test_table_info(1024);
        let region_routes = vec![
            RegionRoute {
                region: Region::new_test(region_id),
                leader_peer: Some(Peer::empty(from_peer_id)),
                ..Default::default()
            },
            // A region outside the migration may have a follower on the candidate.
            RegionRoute {
                region: Region::new_test(RegionId::new(1024, 2)),
                leader_peer: Some(Peer::empty(from_peer_id)),
                follower_peers: vec![Peer::empty(to_peer_id)],
                ..Default::default()
            },
        ];

        env.table_metadata_manager()
            .create_table_metadata(
                table_info,
                TableRouteValue::physical(region_routes),
                HashMap::default(),
            )
            .await
            .unwrap();

        let mut ctx = env.context_factory().new_context(persistent_context);
        let mailbox_ctx = env.mailbox_context();
        let mailbox = mailbox_ctx.mailbox().clone();

        let (tx, rx) = tokio::sync::mpsc::channel(1);

        mailbox_ctx
            .insert_heartbeat_response_receiver(Channel::Datanode(to_peer_id), tx)
            .await;

        send_mock_reply(mailbox, rx, |id| Ok(new_open_region_reply(id, true, None)));
        let procedure_ctx = new_procedure_context();
        let (next, _) = state.next(&mut ctx, &procedure_ctx).await.unwrap();
        let candidate_lease_id = {
            let vc = &ctx.volatile_ctx;
            assert_eq!(vc.opening_region_guards[0].info(), (to_peer_id, region_id));
            vc.opening_region_guards[0].candidate_lease_id()
        };
        assert!(candidate_lease_id.is_some_and(|id| id != 0));
        let regions = HashSet::from([region_id]);
        let registered = |ctx: &Context| {
            ctx.opening_region_keeper
                .extract_operating_regions(to_peer_id, &regions)[&region_id]
                .candidate_lease_id
        };
        assert_eq!(registered(&ctx), candidate_lease_id);

        // A retry of the step keeps the registration and its id.
        state.next(&mut ctx, &procedure_ctx).await.unwrap();
        assert_eq!(ctx.volatile_ctx.opening_region_guards.len(), 1);
        assert_eq!(registered(&ctx), candidate_lease_id);

        let flush_leader_region = next.as_any().downcast_ref::<PreFlushRegion>().unwrap();
        assert_matches!(flush_leader_region, PreFlushRegion);
    }
}
