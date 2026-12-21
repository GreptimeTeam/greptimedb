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

//! The broadcast variant of the distributed merge stage.
//!
//! A [`MaterializeBroadcastJoin`] replaces the pair of per-side `MergeScan`s of a join
//! whose build side is small enough to be materialized once on the frontend:
//!
//! ```text
//! MaterializeBroadcastJoin [remote_input=[
//! Join: probe.number = <slot>.number
//!   MaterializedInput rows=0
//!   <probe fragment>
//! ]]
//!   <build input>
//! ```
//!
//! - `remote_input` is the join template the regions run: its left input is a
//!   [`MaterializedInput`] data slot, its right input is the probe fragment. The probe
//!   fragment is the only table scan of `remote_input`.
//! - `build_input` is the local child: the build side itself. The broadcast planner wraps it in
//!   a [`MaterializeExec`](crate::dist_plan::MaterializeExec) the frontend executes, binds the
//!   produced batches into the data slot, and ships the plan with the data to the regions.
//! - `probe_routing` is the plan the merge stage routes and prunes its regions with: the probe
//!   side's own merge scan input, i.e. what an ordinary `MergeScan` of that side routes on. The
//!   fragment may carry a shell (a filter above a renamed partition column, for instance) whose
//!   predicates an ordinary `MergeScan` never routes on.
//!
//! The stage also serves a `LEFT` join whose small side is its preserved left input: the remote
//! template runs an `INNER` join over a data slot that carries an internal UInt64 occurrence-id
//! column per build row, and the frontend appends the null-extended build rows no probe region
//! matched after the merge stage finished. Such a stage exposes the schema of the `LEFT` join it
//! replaces, which has no occurrence-id column.
//!
//! The stage publishes no remote dynamic filters. Its output spans both joined tables, and a
//! region remaps a pushed filter to its plan by unqualified column name, so a filter on a
//! column both sides share (`ts`) would land on the other side and silently drop rows.
//!
//! [`MaterializedInput`]: crate::dist_plan::MaterializedInput

use std::sync::Arc;

use datafusion_common::{DFSchemaRef, Result};
use datafusion_expr::{Expr, Extension, LogicalPlan, UserDefinedLogicalNodeCore};

/// A merge stage whose remote join reads its build side from a materialized data slot.
#[derive(Debug, Clone, Hash, PartialEq, Eq)]
pub struct MaterializeBroadcastJoin {
    /// The remote join template: a [`MaterializedInput`] data slot joined with the probe
    /// fragment. It is hidden from plan traversal and runs in the regions after the
    /// frontend binds the data slot.
    ///
    /// [`MaterializedInput`]: crate::dist_plan::MaterializedInput
    remote_input: LogicalPlan,
    /// The local child: the build side. The frontend plans and executes it, which is why it is
    /// the only input visible to plan traversal.
    build_input: LogicalPlan,
    /// The plan the merge stage routes and prunes its regions with: the probe side's merge scan
    /// input. The fragment stays what the regions run; this plan selects them.
    probe_routing: Arc<LogicalPlan>,
    /// Schema exposed to the local stage: the schema of `remote_input`, or, for a preserved
    /// build side, the schema of the `LEFT` join the stage replaces.
    output_schema: DFSchemaRef,
    /// Whether `build_input` is the preserved left side of a `LEFT` join: the remote template is
    /// an `INNER` join carrying an internal occurrence-id column, and the local stage appends
    /// the build rows no probe region matched.
    preserved_build: bool,
}

impl PartialOrd for MaterializeBroadcastJoin {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        let Self {
            remote_input,
            build_input,
            probe_routing,
            output_schema,
            preserved_build,
        } = self;
        let Self {
            remote_input: other_remote_input,
            build_input: other_build_input,
            probe_routing: other_probe_routing,
            output_schema: other_output_schema,
            preserved_build: other_preserved_build,
        } = other;

        let ordering = (remote_input, build_input, probe_routing, preserved_build).partial_cmp(&(
            other_remote_input,
            other_build_input,
            other_probe_routing,
            other_preserved_build,
        ));
        match ordering {
            Some(std::cmp::Ordering::Equal) if output_schema != other_output_schema => None,
            ordering => ordering,
        }
    }
}

impl UserDefinedLogicalNodeCore for MaterializeBroadcastJoin {
    fn name(&self) -> &str {
        Self::name()
    }

    /// Only the build side, evaluated by the frontend, is visible: the remote join template is
    /// hidden, like the remote input of a `MergeScan`.
    fn inputs(&self) -> Vec<&LogicalPlan> {
        vec![self.build_input()]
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
            "MaterializeBroadcastJoin [remote_input=[\n{}\n]]",
            self.remote_input()
        )
    }

    fn with_exprs_and_inputs(&self, _exprs: Vec<Expr>, inputs: Vec<LogicalPlan>) -> Result<Self> {
        let mut inputs = inputs.into_iter();
        let Some(build_input) = inputs.next() else {
            return Err(datafusion_common::DataFusionError::Internal(
                "Expect MaterializeBroadcastJoin to have exactly one input".to_string(),
            ));
        };
        if inputs.next().is_some() {
            return Err(datafusion_common::DataFusionError::Internal(
                "Expect MaterializeBroadcastJoin to have exactly one input".to_string(),
            ));
        }
        Ok(Self {
            build_input,
            ..self.clone()
        })
    }
}

impl MaterializeBroadcastJoin {
    /// Creates a broadcast merge stage. `remote_input` runs in the regions and starts with
    /// a [`MaterializedInput`] data slot on its left; `build_input` is the build side, planned
    /// and executed by the frontend, and `probe_routing` is the probe side's merge scan input,
    /// i.e. the plan that routes and prunes the regions.
    ///
    /// [`MaterializedInput`]: crate::dist_plan::MaterializedInput
    pub fn new(
        remote_input: LogicalPlan,
        build_input: LogicalPlan,
        probe_routing: LogicalPlan,
    ) -> Self {
        let output_schema = remote_input.schema().clone();
        Self::with_output_schema(
            remote_input,
            build_input,
            probe_routing,
            output_schema,
            false,
        )
    }

    /// Creates a broadcast merge stage whose materialized build side is the preserved left input
    /// of a `LEFT` join. `remote_input` runs an `INNER` join in the regions and carries an
    /// internal occurrence-id column per build row; `output_schema` is the schema of the `LEFT`
    /// join the stage replaces, which has no occurrence-id column.
    pub fn new_preserved_build(
        remote_input: LogicalPlan,
        build_input: LogicalPlan,
        probe_routing: LogicalPlan,
        output_schema: DFSchemaRef,
    ) -> Self {
        Self::with_output_schema(
            remote_input,
            build_input,
            probe_routing,
            output_schema,
            true,
        )
    }

    fn with_output_schema(
        remote_input: LogicalPlan,
        build_input: LogicalPlan,
        probe_routing: LogicalPlan,
        output_schema: DFSchemaRef,
        preserved_build: bool,
    ) -> Self {
        Self {
            output_schema,
            remote_input,
            build_input,
            probe_routing: Arc::new(probe_routing),
            preserved_build,
        }
    }

    /// Whether the materialized build side is the preserved left input of a `LEFT` join.
    pub fn preserves_build(&self) -> bool {
        self.preserved_build
    }

    pub fn name() -> &'static str {
        "MaterializeBroadcastJoin"
    }

    /// Create a [LogicalPlan::Extension] node from this broadcast merge plan
    pub fn into_logical_plan(self) -> LogicalPlan {
        LogicalPlan::Extension(Extension {
            node: Arc::new(self),
        })
    }

    /// The remote join template, to be executed in the regions.
    pub fn remote_input(&self) -> &LogicalPlan {
        &self.remote_input
    }

    /// The local child, i.e. the build side the frontend materializes.
    pub fn build_input(&self) -> &LogicalPlan {
        &self.build_input
    }

    /// The plan the merge stage routes and prunes its regions with: the probe side's merge scan
    /// input, the plan an ordinary `MergeScan` of that side routes on.
    pub fn probe_routing(&self) -> &LogicalPlan {
        &self.probe_routing
    }
}

#[cfg(test)]
mod tests {
    use datafusion_expr::{LogicalPlanBuilder, col, lit};

    use crate::dist_plan::MaterializedInput;

    use super::*;

    fn literal_plan(alias: &str) -> LogicalPlan {
        LogicalPlanBuilder::empty(true)
            .project(vec![lit(1i64).alias(alias)])
            .unwrap()
            .build()
            .unwrap()
    }

    /// The template of a broadcast stage: the data slot joined with the probe fragment.
    fn template() -> LogicalPlan {
        let slot = MaterializedInput::new(literal_plan("slot").schema().clone(), Vec::new())
            .into_logical_plan();
        LogicalPlanBuilder::from(slot)
            .join_on(
                literal_plan("probe"),
                datafusion_expr::JoinType::Inner,
                vec![col("slot").eq(col("probe"))],
            )
            .unwrap()
            .build()
            .unwrap()
    }

    /// The routing plan decides which regions the stage reads, so it is part of the identity of
    /// the stage: two stages of the same template that route differently are never the same plan.
    #[test]
    fn routing_is_part_of_the_stage_identity() {
        let template = template();
        let routing = literal_plan("probe_routing");
        let node =
            MaterializeBroadcastJoin::new(template.clone(), literal_plan("build"), routing.clone());
        assert_eq!(&routing, node.probe_routing());
        assert_eq!(&template, node.remote_input());

        let other =
            MaterializeBroadcastJoin::new(template, literal_plan("build"), literal_plan("other"));
        assert_ne!(node, other);
        assert!(
            node.partial_cmp(&other)
                .is_some_and(|ordering| ordering != std::cmp::Ordering::Equal),
            "the routing plan must order the stage"
        );

        let rebuilt = node
            .with_exprs_and_inputs(vec![], vec![literal_plan("rebuilt")])
            .unwrap();
        assert_eq!(&routing, rebuilt.probe_routing());
    }

    /// The build side is the only input of the stage: plan traversal plans and evaluates it, so a
    /// rebuild replaces it, while the remote template and the routing plan stay hidden.
    #[test]
    fn the_build_side_is_the_only_input() {
        let template = template();
        let build = literal_plan("build");
        let node =
            MaterializeBroadcastJoin::new(template.clone(), build.clone(), literal_plan("routing"));
        assert_eq!(vec![&build], node.inputs());
        assert_eq!(&build, node.build_input());

        let new_build = literal_plan("rebuilt");
        let rebuilt = node
            .with_exprs_and_inputs(vec![], vec![new_build.clone()])
            .unwrap();
        assert_eq!(&new_build, rebuilt.build_input());
        assert_eq!(&template, rebuilt.remote_input());
        assert_eq!(node.probe_routing(), rebuilt.probe_routing());

        assert!(
            node.with_exprs_and_inputs(vec![], vec![]).is_err(),
            "the stage needs its build side"
        );
        assert!(
            node.with_exprs_and_inputs(vec![], vec![literal_plan("a"), literal_plan("b")])
                .is_err(),
            "the stage has exactly one input"
        );
    }

    /// A preserved build stage exposes the schema of the `LEFT` join it replaces, not the schema
    /// of its remote template with the internal occurrence-id column, and stays distinct from a
    /// probe-preserved stage of the same template.
    #[test]
    fn preserved_build_stage_exposes_the_join_schema() {
        let template = template();
        let output_schema = literal_plan("out").schema().clone();
        let node = MaterializeBroadcastJoin::new_preserved_build(
            template.clone(),
            literal_plan("build"),
            literal_plan("routing"),
            output_schema.clone(),
        );
        assert!(node.preserves_build());
        assert_eq!(&output_schema, node.schema());
        assert_eq!(&template, node.remote_input());

        let probe_preserved =
            MaterializeBroadcastJoin::new(template, literal_plan("build"), literal_plan("routing"));
        assert!(!probe_preserved.preserves_build());
        assert_ne!(node, probe_preserved);
        assert!(
            node.partial_cmp(&probe_preserved)
                .is_some_and(|ordering| ordering != std::cmp::Ordering::Equal),
            "the preserved build mode is part of the stage identity"
        );
    }
}
