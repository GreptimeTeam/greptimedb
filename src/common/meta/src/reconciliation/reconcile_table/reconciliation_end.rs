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

use common_procedure::{Context as ProcedureContext, Status};
use common_telemetry::{info, warn};
use serde::{Deserialize, Serialize};
use snafu::ResultExt;
use tonic::async_trait;

use crate::error::{ReconcilePoisonSnafu, Result};
use crate::reconciliation::reconcile_table::{ReconcileTableContext, State};

/// Clears the poison observed before the region scan once the table schema is consistent.
/// Reconciliation does not replay the original DDL or synchronize table options.
#[derive(Debug, Serialize, Deserialize)]
pub struct ReconciliationEnd;

#[async_trait]
#[typetag::serde]
impl State for ReconciliationEnd {
    async fn next(
        &mut self,
        ctx: &mut ReconcileTableContext,
        procedure_ctx: &ProcedureContext,
    ) -> Result<(Box<dyn State>, Status)> {
        let table_id = ctx.table_id();
        if let Some(scan) = &mut ctx.volatile_ctx.region_scan
            && let Some(poison) = &scan.stale_poison
        {
            poison
                .clear()
                .await
                .context(ReconcilePoisonSnafu { table_id })?;
            // The runner can retry this state if committing the procedure fails.
            scan.stale_poison = None;
            warn!(
                "Cleared poison for table {} (id {table_id}) after reconciling columns. \
                 Retry any failed ALTER of table options such as skip_wal to update all regions.",
                ctx.table_name()
            );
        }

        let table_name = ctx.table_name();
        let metrics = ctx.metrics();

        info!(
            "Physical table reconciliation completed. table_name: {}, table_id: {}, procedure_id: {}, metrics: {}",
            table_name, table_id, procedure_ctx.procedure_id, metrics
        );

        Ok((Box::new(ReconciliationEnd), Status::done()))
    }
}
