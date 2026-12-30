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

use api::v1::meta::{HeartbeatRequest, Role};

use crate::error::Result;
use crate::handler::{HandleControl, HeartbeatAccumulator, HeartbeatHandler};
use crate::metasrv::Context;

/// Clears region reports on the first admitted heartbeat of a term.
pub struct OnLeaderStartHandler;

#[async_trait::async_trait]
impl HeartbeatHandler for OnLeaderStartHandler {
    fn is_acceptable(&self, _: Role) -> bool {
        true
    }

    async fn handle(
        &self,
        _req: &HeartbeatRequest,
        ctx: &mut Context,
        _acc: &mut HeartbeatAccumulator,
    ) -> Result<HandleControl> {
        let Some(election) = &ctx.election else {
            return Ok(HandleControl::Continue);
        };

        if election.in_leader_infancy() {
            ctx.is_infancy = true;
            // A heartbeat admitted in the previous term can finish after the election
            // loop reset. Clear only region reports here. Concurrent heartbeats
            // may already have renewed other nodes' leases in the shared store.
            ctx.leader_region_registry.reset();
        }

        Ok(HandleControl::Continue)
    }
}
