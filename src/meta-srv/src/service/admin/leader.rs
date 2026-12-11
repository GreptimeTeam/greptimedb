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

use axum::extract::State;
use serde::Serialize;
use snafu::ResultExt;

use crate::error::{self, Result};
use crate::metasrv::ElectionRef;
use crate::service::admin::util::{AdminReply, AdminResult};

#[derive(Clone)]
pub struct LeaderHandler {
    pub election: Option<ElectionRef>,
}

impl LeaderHandler {
    async fn get_leader(&self) -> Result<Option<String>> {
        if let Some(election) = &self.election {
            let leader_addr = election.leader().await.context(error::KvBackendSnafu)?.0;
            return Ok(Some(leader_addr));
        }
        Ok(None)
    }
}

#[derive(Serialize)]
struct LeaderResponse {
    leader: Option<String>,
}

/// Get the leader handler.
pub(crate) async fn get(State(handler): State<LeaderHandler>) -> AdminResult {
    let leader = handler.get_leader().await?;
    Ok(AdminReply::with_text(LeaderResponse { leader }, |value| {
        value
            .leader
            .as_deref()
            .unwrap_or("election info is None")
            .into()
    }))
}
