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
use serde::{Deserialize, Serialize};

use crate::metasrv::Metasrv;
use crate::service::admin::util::{self, AdminReply, AdminResult};

#[derive(Clone)]
pub(crate) struct RecoveryHandler {
    pub(crate) metasrv: Arc<Metasrv>,
}

#[derive(Debug, Serialize, Deserialize)]
pub(crate) struct RecoveryResponse {
    pub enabled: bool,
}

/// Get the recovery mode.
pub(crate) async fn status(State(handler): State<RecoveryHandler>) -> AdminResult {
    let enabled = handler
        .metasrv
        .runtime_switch_manager()
        .recovery_mode()
        .await?;
    Ok(AdminReply::new(RecoveryResponse { enabled }))
}

/// Set the recovery mode.
pub(crate) async fn set(State(handler): State<RecoveryHandler>) -> AdminResult {
    util::ensure_leader(&handler.metasrv)?;
    handler
        .metasrv
        .runtime_switch_manager()
        .set_recovery_mode()
        .await?;
    Ok(AdminReply::new(RecoveryResponse { enabled: true }))
}

/// Unset the recovery mode.
pub(crate) async fn unset(State(handler): State<RecoveryHandler>) -> AdminResult {
    util::ensure_leader(&handler.metasrv)?;
    handler
        .metasrv
        .runtime_switch_manager()
        .unset_recovery_mode()
        .await?;
    Ok(AdminReply::new(RecoveryResponse { enabled: false }))
}
