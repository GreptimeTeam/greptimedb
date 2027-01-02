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

use common_meta::instruction::{Instruction, InstructionReply};
use common_meta::peer::Peer;
use common_meta::rpc::router::RegionRoute;
use common_procedure::{Context as ProcedureContext, Status};
use common_telemetry::info;
use common_telemetry::tracing_context::TracingContext;
use futures::future::join_all;
use serde::{Deserialize, Serialize};
use snafu::{OptionExt, ResultExt, ensure};
use store_api::storage::RegionId;

use crate::error::{self, Result};
use crate::handler::HeartbeatMailbox;
use crate::procedure::repartition::group::update_metadata::UpdateMetadata;
use crate::procedure::repartition::group::utils::{
    RegionReply, check_peer_results, group_region_routes_by_peer,
};
use crate::procedure::repartition::group::{Context, State};
use crate::procedure::repartition::plan::TargetRegionDescriptor;
use crate::service::mailbox::MailboxRef;

#[derive(Debug, Serialize, Deserialize)]
pub struct ApplyStagingManifest;

#[async_trait::async_trait]
#[typetag::serde]
impl State for ApplyStagingManifest {
    async fn next(
        &mut self,
        ctx: &mut Context,
        _procedure_ctx: &ProcedureContext,
    ) -> Result<(Box<dyn State>, Status)> {
        self.apply_staging_manifests(ctx).await?;

        Ok((
            Box::new(UpdateMetadata::ExitStaging),
            Status::executing(true),
        ))
    }

    fn as_any(&self) -> &dyn Any {
        self
    }
}

struct ApplyStagingManifestInstructions {
    instructions: HashMap<Peer, Vec<common_meta::instruction::ApplyStagingManifest>>,
    central_region_instruction: Option<(Peer, common_meta::instruction::ApplyStagingManifest)>,
}

impl ApplyStagingManifest {
    fn build_apply_staging_manifest_instructions(
        staging_manifest_paths: &HashMap<RegionId, String>,
        target_routes: &[RegionRoute],
        targets: &[TargetRegionDescriptor],
        central_region_id: RegionId,
    ) -> Result<ApplyStagingManifestInstructions> {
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
        let target_region_routes_by_peer = group_region_routes_by_peer(target_routes);
        let mut instructions = HashMap::with_capacity(target_region_routes_by_peer.len());

        let mut central_region_instruction = None;
        for (peer, mut region_ids) in target_region_routes_by_peer {
            // If the central region is in the target region ids,
            // remove it and build the instruction for the central region.
            if region_ids.contains(&central_region_id) {
                region_ids.retain(|r| *r != central_region_id);
                central_region_instruction = Some((
                    peer.clone(),
                    common_meta::instruction::ApplyStagingManifest {
                        region_id: central_region_id,
                        partition_expr: target_partition_expr_by_region[&central_region_id].clone(),
                        central_region_id,
                        manifest_path: staging_manifest_paths[&central_region_id].clone(),
                    },
                ));
                if region_ids.is_empty() {
                    continue;
                }
            }
            let apply_staging_manifests = region_ids
                .into_iter()
                .map(|region_id| common_meta::instruction::ApplyStagingManifest {
                    region_id,
                    partition_expr: target_partition_expr_by_region[&region_id].clone(),
                    central_region_id,
                    manifest_path: staging_manifest_paths[&region_id].clone(),
                })
                .collect();
            instructions.insert(peer.clone(), apply_staging_manifests);
        }

        Ok(ApplyStagingManifestInstructions {
            instructions,
            central_region_instruction,
        })
    }

    pub(crate) async fn apply_staging_manifests(&self, ctx: &mut Context) -> Result<()> {
        let timer = Instant::now();
        let table_id = ctx.persistent_ctx.table_id;
        let group_id = ctx.persistent_ctx.group_id;
        let staging_manifest_paths = &ctx.persistent_ctx.staging_manifest_paths;
        // Safety: the group prepare result is set in the RepartitionStart state.
        let prepare_result = ctx.persistent_ctx.group_prepare_result.as_ref().unwrap();
        let targets = &ctx.persistent_ctx.targets;
        let target_routes = &prepare_result.target_routes;
        let central_region_id = prepare_result.central_region;
        let ApplyStagingManifestInstructions {
            instructions,
            central_region_instruction,
        } = Self::build_apply_staging_manifest_instructions(
            staging_manifest_paths,
            target_routes,
            targets,
            central_region_id,
        )?;
        let operation_timeout =
            ctx.next_operation_timeout()
                .context(error::ExceededDeadlineSnafu {
                    operation: "Apply staging manifests",
                })?;

        let private_split = ctx.persistent_ctx.is_private_split();
        let instruction_region_count: usize = instructions.values().map(|v| v.len()).sum();
        let (peers, tasks): (Vec<_>, Vec<_>) = instructions
            .iter()
            .map(|(peer, apply_staging_manifests)| {
                (
                    peer,
                    Self::apply_staging_manifest(
                        &ctx.mailbox,
                        &ctx.server_addr,
                        peer,
                        apply_staging_manifests,
                        private_split,
                        operation_timeout,
                    ),
                )
            })
            .unzip();
        info!(
            "Sent apply staging manifests instructions, table_id: {}, group_id: {}, peers: {}, regions: {}",
            table_id,
            group_id,
            peers.len(),
            instruction_region_count
        );

        // Waits for all tasks to complete.
        let results = join_all(tasks).await;
        check_peer_results(
            &peers,
            &results,
            "apply staging manifests",
            format_args!(
                "applying staging manifests for repartition table {table_id}, group id {group_id}"
            ),
        )?;

        if let Some((peer, instruction)) = central_region_instruction {
            info!("Applying staging manifest for central region: {:?}", peer);
            Self::apply_staging_manifest(
                &ctx.mailbox,
                &ctx.server_addr,
                &peer,
                &[instruction],
                private_split,
                operation_timeout,
            )
            .await?;
        }

        ctx.update_apply_staging_manifest_elapsed(timer.elapsed());
        Ok(())
    }

    async fn apply_staging_manifest(
        mailbox: &MailboxRef,
        server_addr: &str,
        peer: &Peer,
        apply_staging_manifests: &[common_meta::instruction::ApplyStagingManifest],
        private_split: bool,
        timeout: Duration,
    ) -> Result<()> {
        let instruction = if private_split {
            Instruction::ApplyPrivateSplitManifests(apply_staging_manifests.to_vec())
        } else {
            Instruction::ApplyStagingManifests(apply_staging_manifests.to_vec())
        };
        let message = crate::procedure::utils::build_message(
            server_addr,
            peer,
            &format!(
                "Apply staging manifests for regions: {:?}",
                apply_staging_manifests
                    .iter()
                    .map(|r| r.region_id)
                    .collect::<Vec<_>>()
            ),
            &instruction,
            Some(TracingContext::from_current_span()),
        )?;
        let now = Instant::now();
        let msg = crate::procedure::utils::send_message(
            mailbox,
            peer,
            message,
            "apply staging manifests",
            timeout,
        )
        .await?;
        let reply = HeartbeatMailbox::json_reply(&msg)?;
        let elapsed = now.elapsed();
        let replies = match reply {
            InstructionReply::ApplyPrivateSplitManifests(reply) if private_split => reply.replies,
            InstructionReply::ApplyStagingManifests(reply) if !private_split => reply.replies,
            _ => {
                return error::UnexpectedInstructionReplySnafu {
                    mailbox_message: msg.to_string(),
                    reason: if private_split {
                        "expect apply private split manifests reply"
                    } else {
                        "expect apply staging manifests reply"
                    },
                }
                .fail();
            }
        };
        let total = replies.len();
        let region_ids = replies.iter().map(|r| r.region_id).collect::<Vec<_>>();
        ensure!(
            !private_split
                || apply_staging_manifests
                    .iter()
                    .map(|r| &r.region_id)
                    .eq(&region_ids),
            error::UnexpectedInstructionReplySnafu {
                mailbox_message: msg.to_string(),
                reason: "expect one reply per requested region, in request order",
            }
        );
        for reply in replies {
            RegionReply::ApplyStaging(&reply).check(peer, &now)?;
        }
        info!(
            "Received apply staging manifests reply, peer: {:?}, total_regions: {}, regions:{:?}, ready: {}, not_ready: 0, with_error: 0, elapsed: {:?}",
            peer, total, region_ids, total, elapsed
        );

        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use api::v1::meta::mailbox_message::Payload;
    use common_meta::instruction::{
        ApplyStagingManifestReply, ApplyStagingManifestsReply, SPLIT_BASE_PREFIX,
    };

    use super::*;
    use crate::procedure::repartition::group::GroupPrepareResult;
    use crate::procedure::repartition::test_util::{
        TestingEnv, new_private_split, test_region_route,
    };
    use crate::service::mailbox::Channel;

    #[tokio::test]
    async fn test_import_requires_the_matching_reply_for_every_target() {
        let mut env = TestingEnv::new();
        let (tx, mut rx) = tokio::sync::mpsc::channel(1);
        env.mailbox_ctx
            .insert_heartbeat_response_receiver(Channel::Datanode(11), tx)
            .await;
        let (mut persistent_ctx, mut split) = new_private_split(&env, 1024).await;
        let source = persistent_ctx.sources[0].region_id();
        for route in &mut split.target_routes {
            route.leader_peer = Some(Peer::empty(11));
        }
        let targets = persistent_ctx.allocated_region_ids.clone();
        persistent_ctx.staging_manifest_paths = targets
            .iter()
            .map(|id| (*id, format!("{SPLIT_BASE_PREFIX}{id}")))
            .collect();
        persistent_ctx.group_prepare_result = Some(GroupPrepareResult {
            source_routes: vec![test_region_route(source, "")],
            target_routes: split.target_routes,
            central_region: source,
            central_region_datanode: Peer::empty(1),
        });
        let mut ctx = env.create_context(persistent_ctx);
        let mailbox = ctx.mailbox.clone();

        let replies = |region_ids: &[RegionId]| {
            ApplyStagingManifestsReply::new(
                region_ids
                    .iter()
                    .map(|region_id| ApplyStagingManifestReply {
                        region_id: *region_id,
                        exists: true,
                        ready: true,
                        error: None,
                    })
                    .collect(),
            )
        };
        let repeated = [targets[0], targets[1], targets[1]];
        let reordered = [targets[0], targets[2], targets[1]];
        let ordinary = InstructionReply::ApplyStagingManifests;
        let private = InstructionReply::ApplyPrivateSplitManifests;
        for (is_private, reply, accepted) in [
            (true, ordinary(replies(&targets)), false),
            (true, private(replies(&targets[..2])), false),
            (true, private(replies(&repeated)), false),
            (true, private(replies(&reordered)), false),
            (true, private(replies(&targets)), true),
            (false, private(replies(&targets)), false),
            (false, ordinary(replies(&targets)), true),
            (false, ordinary(replies(&reordered)), true),
        ] {
            // An ordinary split does not retire its source.
            let retired = is_private.then_some(source).into_iter().collect();
            ctx.persistent_ctx.pending_deallocate_region_ids = retired;
            let respond = async {
                let mut msg = rx.recv().await.unwrap().unwrap().mailbox_message.unwrap();
                match HeartbeatMailbox::json_instruction(&msg).unwrap() {
                    Instruction::ApplyPrivateSplitManifests(_) => assert!(is_private),
                    Instruction::ApplyStagingManifests(_) => assert!(!is_private),
                    other => panic!("unexpected instruction: {other}"),
                }
                msg.payload = Some(Payload::Json(serde_json::to_string(&reply).unwrap()));
                mailbox.on_recv(msg.id, Ok(msg)).await.unwrap();
            };
            let import = async {
                tokio::join!(
                    ApplyStagingManifest.apply_staging_manifests(&mut ctx),
                    respond
                )
            };
            let (result, ()) = tokio::time::timeout(Duration::from_secs(10), import)
                .await
                .unwrap_or_else(|_| panic!("no request was sent for {reply:?}"));
            assert_eq!(result.is_ok(), accepted, "{reply:?}: {result:?}");
        }
    }
}
