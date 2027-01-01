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

//! Which labels of each input a tree needs, so that a scan reads only their columns.
//!
//! A physical metric table can have thousands of tag columns, and a logical table of it a thousand.
//! `a and on (pod) b` needs one label of `b`. Dropping the others must not change which series
//! exist: a duplicate match is an error, and frames between regions and the frontend identify a
//! series by its labels. A narrowed input therefore also carries [`SERIES_ID_LABEL`]. Every path
//! from such an input to the root drops that label, as it drops the labels that were not read.

use std::collections::{BTreeSet, HashMap};
use std::sync::Arc;

use common_query::prelude::OTLP_AGGREGATION_TEMPORALITY_LABEL;
use store_api::metric_engine_consts::DATA_SCHEMA_TSID_COLUMN_NAME;

use crate::native::plan::{
    BoundVectorOp, Grouping, MapOp, NativeExpr, NativeNode, NativeTree, fused_output_tags,
    metadata_labels_keep_series_apart,
};

use crate::vector_match::{Cardinality, MatchingLabels, SetOp};

/// Tells the series of one metric apart when the scan does not read all their labels. The metric
/// engine hashes the labels of a series into it.
pub const SERIES_ID_LABEL: &str = DATA_SCHEMA_TSID_COLUMN_NAME;

/// The labels a consumer reads from the series it is given.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum LabelDemand {
    All,
    Only(BTreeSet<Arc<str>>),
}

impl LabelDemand {
    fn none() -> Self {
        Self::Only(BTreeSet::new())
    }

    fn only(labels: &[Arc<str>]) -> Self {
        Self::none().with(labels)
    }

    fn with(&self, labels: &[Arc<str>]) -> Self {
        self.with_names(labels.iter().map(AsRef::as_ref))
    }

    fn with_names<'a>(&self, labels: impl Iterator<Item = &'a str>) -> Self {
        match self {
            Self::All => Self::All,
            Self::Only(demand) => Self::Only(
                demand
                    .iter()
                    .cloned()
                    .chain(labels.map(Arc::from))
                    .collect(),
            ),
        }
    }

    /// The labels that either consumer reads.
    pub fn union(&self, other: &Self) -> Self {
        match (self, other) {
            (Self::Only(left), Self::Only(right)) => Self::Only(left | right),
            _ => Self::All,
        }
    }
}

/// The labels of each source, by `source_index`, that `tree` needs to answer `output`.
///
/// `source_tags` and `source_metrics` are those of
/// [`merge_label_rewrites`](crate::native::canonicalize::merge_label_rewrites), which must have
/// run: a label set that two series can share is handled by the merge it adds.
pub fn source_label_demands(
    tree: &NativeTree,
    output: &LabelDemand,
    source_tags: &[Vec<String>],
    source_metrics: &[Option<Arc<str>>],
) -> HashMap<usize, LabelDemand> {
    let mut demands = Demands {
        source_tags,
        source_metrics,
        sources: HashMap::new(),
    };
    demands.visit(tree.root(), output);
    demands.sources
}

/// The labels a vector operation reads from its left and right operands, when it must answer
/// `output` and the "many" side may hold any labels.
pub fn matching_label_demands(
    labels: &MatchingLabels,
    cardinality: &Cardinality,
    many: &LabelDemand,
) -> (LabelDemand, LabelDemand) {
    let MatchingLabels::On(on) = labels else {
        return (LabelDemand::All, LabelDemand::All);
    };
    let one = LabelDemand::only(on);
    match cardinality {
        Cardinality::OneToOne => (one.clone(), one),
        Cardinality::ManyToOne(include) => (many.with(on), one.with(include)),
        Cardinality::OneToMany(include) => (one.with(include), many.with(on)),
    }
}

/// The labels a set operation reads from its left and right operands to answer `output`.
pub fn set_label_demands(
    op: SetOp,
    labels: &MatchingLabels,
    output: &LabelDemand,
) -> (LabelDemand, LabelDemand) {
    let MatchingLabels::On(on) = labels else {
        return (LabelDemand::All, LabelDemand::All);
    };
    let kept = output.with(on);
    match op {
        SetOp::And | SetOp::Unless => (kept, LabelDemand::only(on)),
        SetOp::Or => (kept.clone(), kept),
    }
}

struct Demands<'a> {
    source_tags: &'a [Vec<String>],
    source_metrics: &'a [Option<Arc<str>>],
    sources: HashMap<usize, LabelDemand>,
}

impl Demands<'_> {
    fn visit(&mut self, node: &NativeNode, demand: &LabelDemand) {
        stacker::maybe_grow(256 * 1024, 4 * 1024 * 1024, || {
            self.visit_within_stack(node, demand)
        })
    }

    fn visit_within_stack(&mut self, node: &NativeNode, demand: &LabelDemand) {
        // The first child is the vector and the others are scalar parameters, unless the arm says
        // otherwise. A scalar has no labels.
        let input = match &node.expr {
            NativeExpr::Input(input) => {
                let demand = match self.sources.get(&input.source_index) {
                    Some(other) => demand.union(other),
                    None => demand.clone(),
                };
                self.sources.insert(input.source_index, demand);
                return;
            }
            NativeExpr::Scalar(_) | NativeExpr::EvalTime { .. } => return,
            NativeExpr::VectorOf { .. } | NativeExpr::ScalarOf { .. } => LabelDemand::none(),
            NativeExpr::Instant { .. }
            | NativeExpr::ParameterizedMap { .. }
            | NativeExpr::Timestamp { .. } => demand.clone(),
            NativeExpr::Window { op, .. } | NativeExpr::ParameterizedWindow { op, .. } => {
                // `rate` and `increase` choose their kernel by this label.
                let temporality = op
                    .function
                    .delta_temporality_kernel(op.window.range_ms)
                    .map(|_| OTLP_AGGREGATION_TEMPORALITY_LABEL);
                demand.with_names(temporality.into_iter())
            }
            NativeExpr::Map { op, .. } => {
                let mut demand = demand.clone();
                for op in op.ops.iter().rev() {
                    if let MapOp::Label(rewrite) = op {
                        // `label_replace` keeps the destination when its expression does not match.
                        demand = demand.with_names(rewrite.source_labels());
                        if rewrite.destination() == SERIES_ID_LABEL {
                            demand = LabelDemand::All;
                        }
                    }
                }
                demand
            }
            NativeExpr::Aggregate { op, .. } | NativeExpr::ParameterizedAggregate { op, .. } => {
                grouping_demand(&op.group)
            }
            NativeExpr::Vector { op, .. } => match op {
                // `absent` takes its labels from the matchers.
                BoundVectorOp::Absent { .. } => LabelDemand::none(),
                BoundVectorOp::CountValues { group, .. } => grouping_demand(group),
                BoundVectorOp::Sort(_) => demand.clone(),
                // These select or group series by all their labels.
                BoundVectorOp::TopK { .. }
                | BoundVectorOp::LimitK { .. }
                | BoundVectorOp::LimitRatio { .. }
                | BoundVectorOp::Histogram(_) => LabelDemand::All,
            },
            // A merge compares whole label sets.
            NativeExpr::Merge { .. }
            | NativeExpr::ParameterizedTopK { .. }
            | NativeExpr::ParameterizedHistogram { .. } => LabelDemand::All,
            NativeExpr::Info { base, info, .. } => {
                self.visit(base, &LabelDemand::All);
                self.visit(info, &LabelDemand::All);
                return;
            }
            NativeExpr::Set { left, right, op } => {
                let (left_demand, right_demand) = set_label_demands(op.op, &op.labels, demand);
                self.visit(left, &left_demand);
                self.visit(right, &right_demand);
                return;
            }
            NativeExpr::Binary {
                left,
                right,
                matching,
            } => {
                let (left_demand, right_demand) =
                    if left.output.samples().is_none() || right.output.samples().is_none() {
                        (demand.clone(), demand.clone())
                    } else {
                        let keeps_apart = match &matching.cardinality {
                            Cardinality::OneToOne => true,
                            Cardinality::ManyToOne(include) => {
                                self.many_side_stays_apart(left, matching, include)
                            }
                            Cardinality::OneToMany(include) => {
                                self.many_side_stays_apart(right, matching, include)
                            }
                        };
                        let many = match keeps_apart {
                            true => demand,
                            false => &LabelDemand::All,
                        };
                        matching_label_demands(&matching.labels, &matching.cardinality, many)
                    };
                self.visit(left, &left_demand);
                self.visit(right, &right_demand);
                return;
            }
        };
        let mut children = node.expr.children().into_iter();
        if let Some(vector) = children.next() {
            self.visit(vector, &input);
        }
        for parameter in children {
            self.visit(parameter, &LabelDemand::none());
        }
    }

    /// Whether the result labels of a grouped match differ for any two series of its "many" side.
    /// Otherwise two results can share a label set, which is an error that needs all the labels.
    fn many_side_stays_apart(
        &self,
        many: &NativeNode,
        matching: &crate::vector_match::BinaryMatching,
        include: &[Arc<str>],
    ) -> bool {
        let Some(tags) = fused_output_tags(many, self.source_tags) else {
            return false;
        };
        !include.iter().any(|label| {
            label.as_ref() == SERIES_ID_LABEL || tags.iter().any(|tag| tag == label.as_ref())
        }) && (!matching.drops_metric_name()
            || metadata_labels_keep_series_apart(many, self.source_tags, self.source_metrics))
    }
}

fn grouping_demand(group: &Grouping) -> LabelDemand {
    match group {
        Grouping::By(labels) => LabelDemand::only(labels),
        Grouping::Without(_) => LabelDemand::All,
    }
}
