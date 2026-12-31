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

use datafusion_common::{DFSchemaRef, DataFusionError, Result};
use datafusion_expr::{Expr, Extension, LogicalPlan, UserDefinedLogicalNodeCore};

use table::table_name::TableName;

use super::merge_scan::{ColocatedScan, RouteLayout};

/// A leaf on the frontend: both inputs of the hidden join execute at each common leader.
#[derive(Debug, Clone, Hash, PartialEq, Eq)]
pub(crate) struct ColocatedJoin {
    pub remote: LogicalPlan,
    pub table: TableName,
    pub layout: RouteLayout,
    pub scan: ColocatedScan,
}

impl PartialOrd for ColocatedJoin {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        self.remote
            .partial_cmp(&other.remote)
            .filter(|order| !order.is_eq() || self == other)
    }
}

impl ColocatedJoin {
    pub(crate) fn into_logical_plan(self) -> LogicalPlan {
        LogicalPlan::Extension(Extension {
            node: Arc::new(self),
        })
    }
}

impl UserDefinedLogicalNodeCore for ColocatedJoin {
    fn name(&self) -> &str {
        "ColocatedJoin"
    }
    fn inputs(&self) -> Vec<&LogicalPlan> {
        vec![]
    }
    fn schema(&self) -> &DFSchemaRef {
        self.remote.schema()
    }
    fn expressions(&self) -> Vec<Expr> {
        vec![]
    }
    fn fmt_for_explain(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        write!(f, "ColocatedJoin [remote_input=[\n{}\n]]", self.remote)
    }
    fn with_exprs_and_inputs(&self, exprs: Vec<Expr>, inputs: Vec<LogicalPlan>) -> Result<Self> {
        if !exprs.is_empty() || !inputs.is_empty() {
            return Err(DataFusionError::Internal("ColocatedJoin is a leaf".into()));
        }
        Ok(self.clone())
    }
}
