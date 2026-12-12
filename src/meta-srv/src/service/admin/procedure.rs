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

use std::sync::Arc;

use axum::extract::State;
use common_meta::rpc::procedure;
use common_procedure::ProcedureId;
use common_telemetry::info;
use serde::{Deserialize, Serialize};
use snafu::{OptionExt, ResultExt};

use crate::error::{self, RuntimeSwitchManagerSnafu};
use crate::metasrv::Metasrv;
use crate::service::admin::util::{self, AdminQuery, AdminReply, AdminResult};

#[derive(Clone)]
pub struct ProcedureManagerHandler {
    pub metasrv: Arc<Metasrv>,
}

#[derive(Debug, Serialize, Deserialize)]
pub(crate) struct ProcedureManagerStatusResponse {
    status: ProcedureManagerStatus,
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
enum ProcedureManagerStatus {
    Paused,
    Running,
}

/// Get the procedure manager status.
pub(crate) async fn status(State(handler): State<ProcedureManagerHandler>) -> AdminResult {
    Ok(AdminReply::new(
        handler.get_procedure_manager_status().await?,
    ))
}

/// Pause the procedure manager.
pub(crate) async fn pause(State(handler): State<ProcedureManagerHandler>) -> AdminResult {
    Ok(AdminReply::new(handler.pause_procedure_manager().await?))
}

/// Resume the procedure manager.
pub(crate) async fn resume(State(handler): State<ProcedureManagerHandler>) -> AdminResult {
    Ok(AdminReply::new(handler.resume_procedure_manager().await?))
}

impl ProcedureManagerHandler {
    pub(crate) async fn pause_procedure_manager(
        &self,
    ) -> crate::Result<ProcedureManagerStatusResponse> {
        util::ensure_leader(&self.metasrv)?;
        self.metasrv
            .runtime_switch_manager()
            .pasue_procedure()
            .await
            .context(RuntimeSwitchManagerSnafu)?;
        // TODO(weny): Add a record to the system events.
        info!("Pause the procedure manager.");
        Ok(ProcedureManagerStatusResponse {
            status: ProcedureManagerStatus::Paused,
        })
    }

    pub(crate) async fn resume_procedure_manager(
        &self,
    ) -> crate::Result<ProcedureManagerStatusResponse> {
        util::ensure_leader(&self.metasrv)?;
        self.metasrv
            .runtime_switch_manager()
            .resume_procedure()
            .await
            .context(RuntimeSwitchManagerSnafu)?;
        // TODO(weny): Add a record to the system events.
        info!("Resume the procedure manager.");
        Ok(ProcedureManagerStatusResponse {
            status: ProcedureManagerStatus::Running,
        })
    }

    pub(crate) async fn get_procedure_manager_status(
        &self,
    ) -> crate::Result<ProcedureManagerStatusResponse> {
        let is_paused = self
            .metasrv
            .runtime_switch_manager()
            .is_procedure_paused()
            .await
            .context(RuntimeSwitchManagerSnafu)?;
        let response = ProcedureManagerStatusResponse {
            status: if is_paused {
                ProcedureManagerStatus::Paused
            } else {
                ProcedureManagerStatus::Running
            },
        };

        Ok(response)
    }
}

#[derive(Debug, Deserialize)]
pub(crate) struct ProcedureStatusRequest {
    procedure_id: String,
}

#[derive(Debug, Serialize)]
pub(crate) struct ProcedureStatusResponse {
    procedure_id: String,
    status: String,
    error: Option<String>,
}

/// Queries a submitted procedure, independently of the procedure-manager switch.
pub(crate) async fn procedure_status(
    State(metasrv): State<Arc<Metasrv>>,
    AdminQuery(request): AdminQuery<ProcedureStatusRequest>,
) -> AdminResult {
    util::ensure_leader(&metasrv)?;
    let pid = request.procedure_id.parse::<ProcedureId>().map_err(|_| {
        error::InvalidArgumentsSnafu {
            err_msg: format!("invalid procedure id: {}", request.procedure_id),
        }
        .build()
    })?;
    let state = metasrv
        .procedure_manager()
        .procedure_state(pid)
        .await
        .context(error::QueryProcedureSnafu)?
        .with_context(|| error::ProcedureNotFoundSnafu {
            pid: request.procedure_id,
        })?;
    let (_, error) = procedure::procedure_state_to_pb_state(&state);
    Ok(AdminReply::new(ProcedureStatusResponse {
        procedure_id: pid.to_string(),
        status: state.as_str_name().to_string(),
        error: (!error.is_empty()).then_some(error),
    }))
}
