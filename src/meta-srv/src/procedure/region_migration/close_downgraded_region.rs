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

use common_meta::distributed_time_constants::default_distributed_time_constants;
use common_meta::instruction::SimpleReply;
use common_procedure::{Context as ProcedureContext, Status};
use common_telemetry::{info, warn};
use serde::{Deserialize, Serialize};

use crate::error::{self, Result};
use crate::procedure::region_migration::migration_end::RegionMigrationEnd;
use crate::procedure::region_migration::{Context, State};
use crate::procedure::utils::{RegionRequest, instruction_error_result};

#[derive(Debug, Serialize, Deserialize)]
pub struct CloseDowngradedRegion;

#[async_trait::async_trait]
#[typetag::serde]
impl State for CloseDowngradedRegion {
    async fn next(
        &mut self,
        ctx: &mut Context,
        procedure_ctx: &ProcedureContext,
    ) -> Result<(Box<dyn State>, Status)> {
        if let Err(err) = self.close_downgraded_leader_region(ctx).await {
            let downgrade_leader_datanode = &ctx.persistent_ctx.from_peer;
            let region_ids = &ctx.persistent_ctx.region_ids;
            warn!(err; "Failed to close downgraded leader regions: {region_ids:?} on datanode {:?}", downgrade_leader_datanode);
        }
        info!(
            "Region migration is finished: regions: {:?}, from_peer: {}, to_peer: {}, trigger_reason: {}, {}",
            ctx.persistent_ctx.region_ids,
            ctx.persistent_ctx.from_peer,
            ctx.persistent_ctx.to_peer,
            ctx.trigger_reason(procedure_ctx.event_context.as_ref()),
            ctx.volatile_ctx.metrics,
        );
        Ok((Box::new(RegionMigrationEnd), Status::done()))
    }

    fn as_any(&self) -> &dyn Any {
        self
    }
}

impl CloseDowngradedRegion {
    async fn close_downgraded_leader_region(&self, ctx: &Context) -> Result<()> {
        let pc = &ctx.persistent_ctx;
        let downgrade_leader_datanode = &pc.from_peer;
        let region_ids = &pc.region_ids;
        let request = RegionRequest::close_downgraded(
            ctx.server_addr(),
            downgrade_leader_datanode,
            region_ids,
            &ctx.volatile_ctx.owner_terms,
        )?;
        let SimpleReply { result, error } = request
            .send(
                &ctx.mailbox,
                default_distributed_time_constants().region_lease,
            )
            .await?;
        if result {
            Ok(())
        } else if let Some(error) = error {
            instruction_error_result(
                &error,
                format!(
                    "Failed to close downgraded leader region: {region_ids:?} on datanode {:?}, error: {error:?}",
                    downgrade_leader_datanode,
                ),
            )
        } else {
            error::UnexpectedSnafu {
                violated: format!(
                    "Failed to close downgraded leader region: {region_ids:?} on datanode {:?}",
                    downgrade_leader_datanode,
                ),
            }
            .fail()
        }
    }
}
