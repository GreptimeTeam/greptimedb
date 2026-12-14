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
use common_telemetry::info;
use serde::{Deserialize, Serialize};
use snafu::ResultExt;

use crate::error::RuntimeSwitchManagerSnafu;
use crate::metasrv::Metasrv;
use crate::service::admin::util::{self, AdminReply, AdminResult};

#[derive(Clone)]
pub struct MaintenanceHandler {
    pub metasrv: Arc<Metasrv>,
}

#[derive(Debug, Serialize, Deserialize)]
pub(crate) struct MaintenanceResponse {
    enabled: bool,
}

/// Get the maintenance mode.
pub(crate) async fn status(State(handler): State<MaintenanceHandler>) -> AdminResult {
    Ok(AdminReply::new(handler.get_maintenance().await?))
}

/// Set the maintenance mode.
pub(crate) async fn set(State(handler): State<MaintenanceHandler>) -> AdminResult {
    Ok(AdminReply::new(handler.set_maintenance().await?))
}

/// Unset the maintenance mode.
pub(crate) async fn unset(State(handler): State<MaintenanceHandler>) -> AdminResult {
    Ok(AdminReply::new(handler.unset_maintenance().await?))
}

impl MaintenanceHandler {
    pub(crate) async fn get_maintenance(&self) -> crate::Result<MaintenanceResponse> {
        let enabled = self
            .metasrv
            .runtime_switch_manager()
            .maintenance_mode()
            .await
            .context(RuntimeSwitchManagerSnafu)?;
        Ok(MaintenanceResponse { enabled })
    }

    pub(crate) async fn set_maintenance(&self) -> crate::Result<MaintenanceResponse> {
        util::ensure_leader(&self.metasrv)?;
        self.metasrv
            .runtime_switch_manager()
            .set_maintenance_mode()
            .await
            .context(RuntimeSwitchManagerSnafu)?;
        // TODO(weny): Add a record to the system events.
        info!("Enable the maintenance mode.");
        Ok(MaintenanceResponse { enabled: true })
    }

    pub(crate) async fn unset_maintenance(&self) -> crate::Result<MaintenanceResponse> {
        util::ensure_leader(&self.metasrv)?;
        self.metasrv
            .runtime_switch_manager()
            .unset_maintenance_mode()
            .await
            .context(RuntimeSwitchManagerSnafu)?;
        // TODO(weny): Add a record to the system events.
        info!("Disable the maintenance mode.");
        Ok(MaintenanceResponse { enabled: false })
    }
}
