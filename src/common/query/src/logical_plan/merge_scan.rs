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

use std::fmt::{Display, Formatter};
use std::sync::Arc;

use datafusion_common::{DFSchemaRef, Result};
use datafusion_expr::{Expr, Extension, LogicalPlan, UserDefinedLogicalNodeCore};

/// Query-local identity for one remote dynamic filter producer.
///
/// Distinguishes merge scans that share ordinals and child fingerprints.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct RemoteDynFilterProducerId(u64);

impl RemoteDynFilterProducerId {
    /// Creates a producer ID scoped to one query.
    pub fn new(value: u64) -> Self {
        Self(value)
    }
}

impl Display for RemoteDynFilterProducerId {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        write!(f, "{:016x}", self.0)
    }
}

/// A remote subplan whose output is merged into the local query.
#[derive(Debug, Hash, PartialEq, Eq, Clone)]
pub struct MergeScanLogicalPlan {
    /// In logical plan phase it only contains one input
    input: LogicalPlan,
    /// Schema exposed to the local stage.
    output_schema: DFSchemaRef,
    /// If this plan is a placeholder
    is_placeholder: bool,
    /// Assigned after dist-plan rewriting so rewriters only deal with plan shape.
    remote_dyn_filter_producer_id: Option<RemoteDynFilterProducerId>,
}

impl PartialOrd for MergeScanLogicalPlan {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        let Self {
            input,
            output_schema,
            is_placeholder,
            remote_dyn_filter_producer_id,
        } = self;
        let Self {
            input: other_input,
            output_schema: other_output_schema,
            is_placeholder: other_is_placeholder,
            remote_dyn_filter_producer_id: other_remote_dyn_filter_producer_id,
        } = other;

        let ordering = (input, is_placeholder, remote_dyn_filter_producer_id).partial_cmp(&(
            other_input,
            other_is_placeholder,
            other_remote_dyn_filter_producer_id,
        ));
        match ordering {
            Some(std::cmp::Ordering::Equal) if output_schema != other_output_schema => None,
            ordering => ordering,
        }
    }
}

impl UserDefinedLogicalNodeCore for MergeScanLogicalPlan {
    fn name(&self) -> &str {
        Self::name()
    }

    // Prevent further optimization.
    // The input can be retrieved by `self.input()`
    fn inputs(&self) -> Vec<&LogicalPlan> {
        vec![]
    }

    fn schema(&self) -> &DFSchemaRef {
        &self.output_schema
    }

    // Prevent further optimization
    fn expressions(&self) -> Vec<Expr> {
        vec![]
    }

    fn fmt_for_explain(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        write!(
            f,
            "MergeScan [is_placeholder={}, remote_input=[\n{}\n]]",
            self.is_placeholder, self.input
        )
    }

    fn with_exprs_and_inputs(&self, _exprs: Vec<Expr>, _inputs: Vec<LogicalPlan>) -> Result<Self> {
        Ok(self.clone())
    }
}

impl MergeScanLogicalPlan {
    /// Creates a merge scan with the input plan's schema.
    pub fn new(input: LogicalPlan, is_placeholder: bool) -> Self {
        Self {
            output_schema: input.schema().clone(),
            input,
            is_placeholder,
            remote_dyn_filter_producer_id: None,
        }
    }

    /// Replaces the schema exposed to the local stage.
    pub fn with_output_schema(mut self, output_schema: DFSchemaRef) -> Self {
        self.output_schema = output_schema;
        self
    }

    /// Assigns the producer ID after distributed plan rewriting.
    pub fn with_remote_dyn_filter_producer_id(
        mut self,
        remote_dyn_filter_producer_id: RemoteDynFilterProducerId,
    ) -> Self {
        self.remote_dyn_filter_producer_id = Some(remote_dyn_filter_producer_id);
        self
    }

    /// Returns the extension name used in Substrait plans.
    pub fn name() -> &'static str {
        "MergeScan"
    }

    /// Wraps the merge scan in a [`LogicalPlan::Extension`].
    pub fn into_logical_plan(self) -> LogicalPlan {
        LogicalPlan::Extension(Extension {
            node: Arc::new(self),
        })
    }

    /// Returns whether this node is a placeholder.
    pub fn is_placeholder(&self) -> bool {
        self.is_placeholder
    }

    /// Returns the remote subplan.
    pub fn input(&self) -> &LogicalPlan {
        &self.input
    }

    /// Returns the producer ID assigned to this merge scan, if any.
    pub fn remote_dyn_filter_producer_id(&self) -> Option<RemoteDynFilterProducerId> {
        self.remote_dyn_filter_producer_id
    }
}
