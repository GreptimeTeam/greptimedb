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

use axum::Json;
use axum::extract::{self, State};
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use common_meta::ddl::allocator::resource_id::ResourceIdAllocatorRef;
use common_meta::key::runtime_switch::RuntimeSwitchManagerRef;
use serde::{Deserialize, Serialize};
use servers::http::result::error_result::ErrorResponse;
use snafu::{ResultExt, ensure};

use crate::error::{
    PeekSequenceSnafu, Result, RuntimeSwitchManagerSnafu, SetNextSequenceSnafu, UnexpectedSnafu,
};
use crate::metasrv::Metasrv;
use crate::service::admin::util;

#[derive(Clone)]
pub(crate) struct TableIdAllocatorHandler {
    pub(crate) table_id_allocator: ResourceIdAllocatorRef,
    pub(crate) runtime_switch_manager: RuntimeSwitchManagerRef,
    pub(crate) metasrv: Arc<Metasrv>,
}

impl TableIdAllocatorHandler {
    async fn set_next_table_id(&self, next_table_id: u32) -> Result<()> {
        // `jump_to` only drops this node's cached range, so on a follower the leader
        // keeps allocating from its stale range.
        util::ensure_leader(&self.metasrv)?;
        ensure!(
            self.runtime_switch_manager
                .recovery_mode()
                .await
                .context(RuntimeSwitchManagerSnafu)?,
            UnexpectedSnafu {
                violated: "Setting next table id is only allowed in recovery mode",
            }
        );

        self.table_id_allocator
            .jump_to(next_table_id as u64)
            .await
            .context(SetNextSequenceSnafu)
    }

    async fn peek_table_id(&self) -> Result<u32> {
        let next_table_id = self
            .table_id_allocator
            .peek()
            .await
            .context(PeekSequenceSnafu)?;
        Ok(next_table_id as u32)
    }
}

#[derive(Debug, Serialize, Deserialize)]
pub(crate) struct NextTableIdResponse {
    pub(crate) next_table_id: u32,
}

#[derive(Debug, Serialize, Deserialize)]
pub(crate) struct ResetTableIdRequest {
    pub(crate) next_table_id: u32,
}

/// Set the next table id.
#[axum_macros::debug_handler]
pub(crate) async fn set_next_table_id(
    State(handler): State<TableIdAllocatorHandler>,
    extract::Json(ResetTableIdRequest { next_table_id }): extract::Json<ResetTableIdRequest>,
) -> Response {
    match handler.set_next_table_id(next_table_id).await {
        Ok(_) => (StatusCode::OK, Json(NextTableIdResponse { next_table_id })).into_response(),
        Err(e) => ErrorResponse::from_error(e).into_response(),
    }
}

/// Get the next table id without incrementing the sequence.
#[axum_macros::debug_handler]
pub(crate) async fn get_next_table_id(State(handler): State<TableIdAllocatorHandler>) -> Response {
    match handler.peek_table_id().await {
        Ok(next_table_id) => {
            (StatusCode::OK, Json(NextTableIdResponse { next_table_id })).into_response()
        }
        Err(e) => ErrorResponse::from_error(e).into_response(),
    }
}
