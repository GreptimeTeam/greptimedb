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

use common_meta::instruction::{
    Instruction, InstructionReply, RemapManifestReply, split_phase_of_manifest,
};
use common_meta::peer::Peer;
use common_procedure::{Context as ProcedureContext, Status};
use common_telemetry::tracing_context::TracingContext;
use common_telemetry::{info, warn};
use serde::{Deserialize, Serialize};
use snafu::{OptionExt, ResultExt, ensure};
use store_api::region_engine::SplitPhase;
use store_api::storage::RegionId;

use crate::error::{self, Result};
use crate::handler::HeartbeatMailbox;
use crate::procedure::repartition::group::apply_staging_manifest::ApplyStagingManifest;
use crate::procedure::repartition::group::{Context, State};
use crate::procedure::repartition::plan::{SourceRegionDescriptor, TargetRegionDescriptor};
use crate::procedure::utils::instruction_error_result;
use crate::service::mailbox::MailboxRef;

#[derive(Debug, Serialize, Deserialize)]
pub(crate) struct RemapManifest;

#[async_trait::async_trait]
#[typetag::serde]
impl State for RemapManifest {
    async fn next(
        &mut self,
        ctx: &mut Context,
        _procedure_ctx: &ProcedureContext,
    ) -> Result<(Box<dyn State>, Status)> {
        let phase = ctx
            .persistent_ctx
            .is_private_split()
            .then_some(SplitPhase::Delta);
        Self::remap(ctx, phase).await?;
        Ok((Box::new(ApplyStagingManifest), Status::executing(true)))
    }

    fn as_any(&self) -> &dyn Any {
        self
    }
}

impl RemapManifest {
    /// Remaps the ordinary staging manifest or one phase of a private split.
    pub(crate) async fn remap(ctx: &mut Context, split_phase: Option<SplitPhase>) -> Result<()> {
        let timer = Instant::now();
        let prepare_result = ctx.persistent_ctx.group_prepare_result.as_ref().unwrap();
        let remap = Self::build_remap_manifest_instructions(
            &ctx.persistent_ctx.sources,
            &ctx.persistent_ctx.targets,
            &ctx.persistent_ctx.region_mapping,
            prepare_result.central_region,
            ctx.volatile_ctx.use_remap_staging_blob,
            split_phase,
        )?;
        let operation_timeout =
            ctx.next_operation_timeout()
                .context(error::ExceededDeadlineSnafu {
                    operation: "Remap manifests",
                })?;
        let manifest_paths = Self::remap_manifests(
            &ctx.mailbox,
            &ctx.server_addr,
            &prepare_result.central_region_datanode,
            &remap,
            operation_timeout,
        )
        .await?;
        let table_id = ctx.persistent_ctx.table_id;
        let group_id = ctx.persistent_ctx.group_id;
        let manifest_count = manifest_paths.len();
        let input_region_count = ctx.persistent_ctx.sources.len();
        let target_region_count = ctx.persistent_ctx.targets.len();
        info!(
            "Remap manifests finished for repartition, table_id: {}, group_id: {}, input_regions: {}, target_regions: {}, manifest_paths: {}",
            table_id, group_id, input_region_count, target_region_count, manifest_count
        );

        if manifest_paths.len() != ctx.persistent_ctx.targets.len() {
            warn!(
                "Mismatch in manifest paths count: expected {}, got {}. This occurred during remapping manifests for group {} and table {}.",
                ctx.persistent_ctx.targets.len(),
                manifest_paths.len(),
                group_id,
                table_id
            );
        }

        if let Some(phase) = split_phase {
            ensure!(
                ctx.persistent_ctx.targets.iter().all(|target| {
                    manifest_paths
                        .get(&target.region_id)
                        .is_some_and(|path| split_phase_of_manifest(path) == Some(phase))
                }),
                error::UnexpectedSnafu {
                    violated: format!("Missing or stale {phase:?} split manifest")
                }
            );
        }
        ctx.persistent_ctx.staging_manifest_paths = manifest_paths;
        ctx.update_remap_manifest_elapsed(timer.elapsed());
        Ok(())
    }

    fn build_remap_manifest_instructions(
        source_regions: &[SourceRegionDescriptor],
        target_regions: &[TargetRegionDescriptor],
        region_mapping: &HashMap<RegionId, Vec<RegionId>>,
        central_region_id: RegionId,
        use_remap_staging_blob: bool,
        split_phase: Option<SplitPhase>,
    ) -> Result<common_meta::instruction::RemapManifest> {
        let new_partition_exprs = target_regions
            .iter()
            .map(|r| {
                Ok((
                    r.region_id,
                    r.partition_expr
                        .as_json_str()
                        .context(error::SerializePartitionExprSnafu)?,
                ))
            })
            .collect::<Result<HashMap<RegionId, String>>>()?;

        Ok(common_meta::instruction::RemapManifest {
            region_id: central_region_id,
            input_regions: source_regions.iter().map(|r| r.region_id()).collect(),
            region_mapping: region_mapping.clone(),
            new_partition_exprs,
            validate_only: false,
            // Private targets do not negotiate staging blobs. Both phases need full manifests.
            use_remap_staging_blob: split_phase.is_none() && use_remap_staging_blob,
            split_phase,
        })
    }

    async fn remap_manifests(
        mailbox: &MailboxRef,
        server_addr: &str,
        peer: &Peer,
        remap: &common_meta::instruction::RemapManifest,
        timeout: Duration,
    ) -> Result<HashMap<RegionId, String>> {
        let instruction = Instruction::RemapManifest(remap.clone());
        let message = crate::procedure::utils::build_message(
            server_addr,
            peer,
            &format!(
                "Remap manifests, central region: {}, input regions: {:?}",
                remap.region_id, remap.input_regions
            ),
            &instruction,
            Some(TracingContext::from_current_span()),
        )?;
        let now = Instant::now();
        let msg = crate::procedure::utils::send_message(
            mailbox,
            peer,
            message,
            "remap manifests",
            timeout,
        )
        .await?;
        let reply = HeartbeatMailbox::json_reply(&msg)?;
        let elapsed = now.elapsed();
        let InstructionReply::RemapManifest(reply) = reply else {
            return error::UnexpectedInstructionReplySnafu {
                mailbox_message: msg.to_string(),
                reason: "expect remap manifest reply",
            }
            .fail();
        };
        let manifest_count = reply.manifest_paths.len();
        info!(
            "Received remap manifest reply for central_region: {}, manifest_paths: {}, elapsed: {:?}",
            remap.region_id, manifest_count, elapsed
        );

        Self::handle_remap_manifest_reply(remap.region_id, reply, &now, peer)
    }

    fn handle_remap_manifest_reply(
        region_id: RegionId,
        RemapManifestReply {
            exists,
            manifest_paths,
            error,
        }: RemapManifestReply,
        now: &Instant,
        peer: &Peer,
    ) -> Result<HashMap<RegionId, String>> {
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
                &error,
                format!(
                    "Failed to remap manifest on datanode {:?}, error: {:?}, elapsed: {:?}",
                    peer,
                    error,
                    now.elapsed()
                ),
            );
        }

        Ok(manifest_paths)
    }
}

#[cfg(test)]
mod tests {
    use api::v1::meta::mailbox_message::Payload;
    use common_meta::instruction::{SPLIT_BASE_PREFIX, SPLIT_DELTA_PREFIX};

    use super::*;
    use crate::procedure::repartition::group::GroupPrepareResult;
    use crate::procedure::repartition::test_util::{
        TestingEnv, new_private_split, test_region_route,
    };
    use crate::service::mailbox::Channel;

    #[tokio::test]
    async fn test_remap_requires_the_exported_phase_for_every_private_target() {
        let mut env = TestingEnv::new();
        let (tx, mut rx) = tokio::sync::mpsc::channel(1);
        env.mailbox_ctx
            .insert_heartbeat_response_receiver(Channel::Datanode(1), tx)
            .await;
        let (mut persistent_ctx, split) = new_private_split(&env, 1024).await;
        let source = persistent_ctx.sources[0].region_id();
        persistent_ctx.group_prepare_result = Some(GroupPrepareResult {
            source_routes: vec![test_region_route(source, "")],
            target_routes: split.target_routes,
            central_region: source,
            central_region_datanode: Peer::empty(1),
        });
        let mut ctx = env.create_context(persistent_ctx);
        ctx.volatile_ctx.use_remap_staging_blob = true;
        let mailbox = ctx.mailbox.clone();

        // A datanode that predates the phases returns the path of an ordinary remap.
        for (is_private, prefix, exported, accepted) in [
            (true, "staging/", &[2, 3, 4][..], false),
            (true, SPLIT_BASE_PREFIX, &[2, 3, 4], false),
            (true, SPLIT_DELTA_PREFIX, &[2, 3], false),
            (true, SPLIT_DELTA_PREFIX, &[2, 3, 5], false),
            (true, SPLIT_DELTA_PREFIX, &[2, 3, 4], true),
            (false, "staging/", &[2, 3, 4], true),
        ] {
            // An ordinary split does not retire its source.
            let retired = is_private.then_some(source).into_iter().collect();
            ctx.persistent_ctx.pending_deallocate_region_ids = retired;
            let respond = async {
                let mut msg = rx.recv().await.unwrap().unwrap().mailbox_message.unwrap();
                let instruction = HeartbeatMailbox::json_instruction(&msg).unwrap();
                let Instruction::RemapManifest(remap) = instruction else {
                    panic!("unexpected instruction: {instruction}");
                };
                assert_eq!(remap.split_phase, is_private.then_some(SplitPhase::Delta));
                assert_eq!(remap.use_remap_staging_blob, !is_private);
                let reply = InstructionReply::RemapManifest(RemapManifestReply {
                    exists: true,
                    manifest_paths: exported
                        .iter()
                        .map(|number| (RegionId::new(1024, *number), format!("{prefix}{number}")))
                        .collect(),
                    error: None,
                });
                msg.payload = Some(Payload::Json(serde_json::to_string(&reply).unwrap()));
                mailbox.on_recv(msg.id, Ok(msg)).await.unwrap();
            };
            let mut state = RemapManifest;
            let procedure_ctx = TestingEnv::procedure_context();
            let export = async { tokio::join!(state.next(&mut ctx, &procedure_ctx), respond) };
            let (result, ()) = tokio::time::timeout(Duration::from_secs(10), export)
                .await
                .unwrap_or_else(|_| panic!("no request was sent for {prefix} {exported:?}"));
            let result = result.map(|_| ());
            assert_eq!(
                result.is_ok(),
                accepted,
                "{prefix} {exported:?}: {result:?}"
            );
        }
    }
}
