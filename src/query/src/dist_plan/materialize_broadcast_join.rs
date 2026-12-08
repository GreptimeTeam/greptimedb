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
//!   Materialize(build)
//! ```
//!
//! - `remote_input` is the join template the regions run: its left input is a
//!   [`MaterializedInput`] data slot, its right input is the probe fragment. The probe
//!   fragment is the only table scan of `remote_input`.
//! - `build_input` is the local child: a [`MaterializeLogicalPlan`] over the build side.
//!   The frontend plans and executes it, binds the produced batches into the data slot,
//!   and ships the plan with the data to the regions.
//! - `probe_routing` is the plan the merge stage routes and prunes its regions with, when it
//!   differs from the probe fragment: the fragment may carry a shell (a filter above a
//!   renamed partition column, for instance) whose predicates an ordinary `MergeScan` never
//!   routes on.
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
    /// The local child: the [`Materialize`] stage over the build side. The frontend plans
    /// and executes it, which is why it is the only input visible to plan traversal.
    ///
    /// [`Materialize`]: crate::dist_plan::MaterializeLogicalPlan
    build_input: LogicalPlan,
    /// The plan the merge stage routes its regions with, when the probe fragment is not the
    /// plan to prune on. It is the probe side's own merge scan input, i.e. what an ordinary
    /// `MergeScan` routes with; the fragment stays what the regions run.
    probe_routing: Option<Arc<LogicalPlan>>,
    /// Schema exposed to the local stage, i.e. the schema of `remote_input`.
    output_schema: DFSchemaRef,
}

impl PartialOrd for MaterializeBroadcastJoin {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        let Self {
            remote_input,
            build_input,
            probe_routing,
            output_schema,
        } = self;
        let Self {
            remote_input: other_remote_input,
            build_input: other_build_input,
            probe_routing: other_probe_routing,
            output_schema: other_output_schema,
        } = other;

        let ordering = (remote_input, build_input, probe_routing).partial_cmp(&(
            other_remote_input,
            other_build_input,
            other_probe_routing,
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

    /// Only the local materialization of the build side is visible: the remote join
    /// template is hidden, like the remote input of a `MergeScan`.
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
            return Ok(self.clone());
        };
        if inputs.next().is_some() {
            return Err(datafusion_common::DataFusionError::Internal(
                "Expect MaterializeBroadcastJoin to have at most one input".to_string(),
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
    /// a [`MaterializedInput`] data slot on its left; `build_input` is the local
    /// `Materialize` stage over the build side.
    ///
    /// [`MaterializedInput`]: crate::dist_plan::MaterializedInput
    pub fn new(remote_input: LogicalPlan, build_input: LogicalPlan) -> Self {
        Self {
            output_schema: remote_input.schema().clone(),
            remote_input,
            build_input,
            probe_routing: None,
        }
    }

    /// Routes the merge stage on `probe_routing` instead of on the probe fragment of the
    /// template.
    ///
    /// The fragment is what the regions run, shell included, so its predicates name the
    /// columns of the boundary rather than the columns of the table: a filter over a renamed
    /// partition column must not select the regions, because pruning matches bare column names
    /// and would keep the wrong ones. Pass the probe side's merge scan input to route exactly
    /// as the ordinary `MergeScan` of that side does.
    pub fn with_probe_routing(mut self, probe_routing: LogicalPlan) -> Self {
        self.probe_routing = Some(Arc::new(probe_routing));
        self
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

    /// The local child, i.e. the `Materialize` stage over the build side.
    pub fn build_input(&self) -> &LogicalPlan {
        &self.build_input
    }

    /// The probe fragment of the remote join: the plan the regions read for the probe side.
    ///
    /// It is the only table scan of `remote_input`. Routing uses [`Self::probe_routing`] when
    /// the stage carries one, so the fragment only describes the rows the regions produce.
    pub fn probe_input(&self) -> Option<&LogicalPlan> {
        fn probe_of(plan: &LogicalPlan) -> Option<&LogicalPlan> {
            if let LogicalPlan::Join(join) = plan {
                if is_data_slot(&join.left) {
                    return Some(&join.right);
                }
                if is_data_slot(&join.right) {
                    return Some(&join.left);
                }
                return None;
            }

            match plan.inputs().as_slice() {
                [input] => probe_of(input),
                _ => None,
            }
        }

        fn is_data_slot(plan: &LogicalPlan) -> bool {
            matches!(plan, LogicalPlan::Extension(extension)
                if extension.node.as_any().is::<crate::dist_plan::MaterializedInput>())
        }

        probe_of(&self.remote_input)
    }

    /// The plan the merge stage selects its regions with: the probe side's merge scan input
    /// when the stage was built from a distributed join, else the template's probe fragment.
    pub fn probe_routing(&self) -> Option<&LogicalPlan> {
        self.probe_routing.as_deref().or_else(|| self.probe_input())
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

    fn broadcast_join() -> MaterializeBroadcastJoin {
        let remote_input = LogicalPlanBuilder::from(literal_plan("slot"))
            .join_on(
                literal_plan("probe"),
                datafusion_expr::JoinType::Inner,
                vec![col("probe").eq(col("slot"))],
            )
            .unwrap()
            .build()
            .unwrap();
        MaterializeBroadcastJoin::new(remote_input, literal_plan("build"))
    }

    #[test]
    fn only_the_build_side_is_a_visible_input() {
        let node = broadcast_join();

        assert_eq!(vec![node.build_input()], node.inputs());
        assert_eq!(node.remote_input().schema(), node.schema());
    }

    #[test]
    fn probe_input_skips_the_data_slot_and_the_schema_projection() {
        let probe = literal_plan("probe");
        let slot = MaterializedInput::new(literal_plan("slot").schema().clone(), Vec::new())
            .into_logical_plan();
        let join = LogicalPlanBuilder::from(slot)
            .join_on(
                probe.clone(),
                datafusion_expr::JoinType::Inner,
                vec![col("slot").eq(col("probe"))],
            )
            .unwrap()
            .build()
            .unwrap();
        // A swapped join restores its output order with a projection above the template join.
        let remote_input = LogicalPlanBuilder::from(join)
            .project(vec![col("probe")])
            .unwrap()
            .build()
            .unwrap();
        let node = MaterializeBroadcastJoin::new(remote_input, literal_plan("build"));

        assert_eq!(Some(&probe), node.probe_input());
    }

    #[test]
    fn explain_shows_the_remote_template_and_the_local_child() {
        let node = broadcast_join();
        let explained = node
            .clone()
            .into_logical_plan()
            .display_indent()
            .to_string();

        assert!(
            explained.starts_with("MaterializeBroadcastJoin [remote_input=["),
            "{explained}"
        );
        assert!(
            explained.contains(&format!("remote_input=[\n{}\n]]", node.remote_input())),
            "{explained}"
        );
        assert_eq!(vec![node.build_input()], node.inputs());
    }

    #[test]
    fn with_exprs_and_inputs_rebuilds_the_local_child() {
        let node = broadcast_join();
        let replacement = literal_plan("another_build");

        let rebuilt = node
            .with_exprs_and_inputs(vec![], vec![replacement.clone()])
            .unwrap();
        assert_eq!(&replacement, rebuilt.build_input());
        assert_eq!(node.remote_input(), rebuilt.remote_input());
        assert_eq!(node.schema(), rebuilt.schema());
        assert_eq!(
            node.clone(),
            node.with_exprs_and_inputs(vec![], vec![]).unwrap()
        );
    }

    #[test]
    fn probe_routing_overrides_the_probe_fragment() {
        let probe = literal_plan("probe");
        let slot = MaterializedInput::new(literal_plan("slot").schema().clone(), Vec::new())
            .into_logical_plan();
        let template = LogicalPlanBuilder::from(slot)
            .join_on(
                probe.clone(),
                datafusion_expr::JoinType::Inner,
                vec![col("slot").eq(col("probe"))],
            )
            .unwrap()
            .build()
            .unwrap();
        let node = MaterializeBroadcastJoin::new(template, literal_plan("build"));
        // Without a routing plan the stage routes on the fragment of the template.
        assert_eq!(Some(&probe), node.probe_input());
        assert_eq!(node.probe_input(), node.probe_routing());

        let routing = literal_plan("probe_routing");
        let routed = node.clone().with_probe_routing(routing.clone());
        assert_eq!(Some(&routing), routed.probe_routing());
        // The fragment the regions run is unchanged: only the route moves.
        assert_eq!(node.probe_input(), routed.probe_input());
        assert_eq!(node.remote_input(), routed.remote_input());
        // The routing plan is part of the node's identity, so two stages that route
        // differently are never treated as the same plan.
        assert_ne!(node, routed);
        let rebuilt = routed
            .with_exprs_and_inputs(vec![], vec![routed.build_input().clone()])
            .unwrap();
        assert_eq!(routed, rebuilt);
        assert_eq!(Some(&routing), rebuilt.probe_routing());
    }
}
