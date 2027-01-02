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

//! Which labels of each input a tree needs, so that a scan reads or keeps only those.
//!
//! A physical metric table can have thousands of tag columns, and a logical table of it a thousand.
//! `a and on (pod) b` needs one label of `b`, and `a and b` needs only to know which series of `b`
//! have the label set of a series of `a`. A narrowed input has one more label, which stands for the
//! labels that it dropped:
//!
//! - [`SERIES_ID_LABEL`] keeps its series apart. A duplicate match is an error, and frames between
//!   regions and the frontend identify a series by its labels. The scan does not read the dropped
//!   labels.
//! - [`UNREAD_LABELS`] also compares them with those of other inputs, narrowed or not. The scan
//!   reads the dropped labels and keeps a digest of them per series.
//!
//! Every path from such an input to the root drops that label, as it drops the labels it stands for.

use std::collections::{BTreeSet, HashMap, HashSet};
use std::sync::Arc;

use common_query::prelude::OTLP_AGGREGATION_TEMPORALITY_LABEL;
use datatypes::series::UNREAD_LABELS;
use store_api::metric_engine_consts::DATA_SCHEMA_TSID_COLUMN_NAME;

use crate::grid_series::METADATA_LABELS;
use crate::histogram_eval::BUCKET_LABEL;
use crate::native::plan::{
    BoundVectorOp, Grouping, MapOp, NativeExpr, NativeNode, NativeTree, fused_output_tags,
    metadata_labels_keep_series_apart, unifies_its_own_contributions,
};
use crate::vector_match::{BinaryMatching, Cardinality, FillValues, MatchingLabels, SetOp};

/// Tells the series of one metric apart when the scan does not read all their labels. The metric
/// engine hashes the labels of a series into it.
pub const SERIES_ID_LABEL: &str = DATA_SCHEMA_TSID_COLUMN_NAME;

/// The labels a consumer reads from the series it is given.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum LabelDemand {
    All,
    Only {
        labels: BTreeSet<Arc<str>>,
        /// Whether the consumer compares the label sets of series. Otherwise the series only have
        /// to stay apart.
        compared: bool,
    },
}

impl LabelDemand {
    /// The demand of a consumer that reads no label.
    pub fn none() -> Self {
        Self::Only {
            labels: BTreeSet::new(),
            compared: false,
        }
    }

    fn only(labels: &[Arc<str>]) -> Self {
        Self::none().with(labels)
    }

    fn with(&self, labels: &[Arc<str>]) -> Self {
        self.with_names(labels.iter().map(AsRef::as_ref))
    }

    fn with_names<'a>(&self, names: impl IntoIterator<Item = &'a str>) -> Self {
        match self {
            Self::All => Self::All,
            Self::Only { labels, compared } => Self::Only {
                labels: labels
                    .iter()
                    .cloned()
                    .chain(names.into_iter().map(Arc::from))
                    .collect(),
                compared: *compared,
            },
        }
    }

    /// This demand of a consumer that also compares label sets without the `excluded` labels. A
    /// digest cannot leave a label out, so those are read, as are the labels that go with the
    /// metric name.
    fn comparing(&self, excluded: &[Arc<str>]) -> Self {
        let mut demand = self.with(excluded).with_names(METADATA_LABELS);
        if let Self::Only { compared, .. } = &mut demand {
            *compared = true;
        }
        demand
    }

    /// The labels of `tags` that the consumer does not read, or `None` when it reads all of them.
    pub fn dropped(&self, tags: &[String]) -> Option<DroppedLabels> {
        let Self::Only { labels, compared } = self else {
            return None;
        };
        // A query that names a stand-in label must still find its own labels.
        if labels.iter().any(|label| is_stand_in(label)) || tags.iter().any(|tag| is_stand_in(tag))
        {
            return None;
        }
        let dropped = tags
            .iter()
            .filter(|tag| tag.as_str() != "__name__" && !labels.contains(tag.as_str()))
            .cloned()
            .collect::<HashSet<_>>();
        (!dropped.is_empty()).then_some(DroppedLabels {
            labels: dropped,
            compared: *compared,
        })
    }

    fn compares(&self) -> bool {
        matches!(self, Self::Only { compared: true, .. })
    }

    /// The labels that either consumer reads.
    pub fn union(&self, other: &Self) -> Self {
        match (self, other) {
            (
                Self::Only { labels, compared },
                Self::Only {
                    labels: other,
                    compared: other_compared,
                },
            ) => Self::Only {
                labels: labels | other,
                compared: *compared || *other_compared,
            },
            _ => Self::All,
        }
    }
}

/// Whether `label` stands for labels that an input dropped.
pub fn is_stand_in(label: &str) -> bool {
    label == SERIES_ID_LABEL || label == UNREAD_LABELS
}

/// The labels that an input loses.
#[derive(Debug)]
pub struct DroppedLabels {
    pub labels: HashSet<String>,
    /// Whether the consumer compares them, so that the scan must still read them.
    pub compared: bool,
}

impl DroppedLabels {
    /// `tags` without these labels, and with the label that stands for them.
    pub fn kept(&self, tags: &[String]) -> Vec<String> {
        let stand_in = match self.compared {
            true => UNREAD_LABELS,
            false => SERIES_ID_LABEL,
        };
        tags.iter()
            .filter(|tag| !self.labels.contains(*tag))
            .cloned()
            .chain(std::iter::once(stand_in.to_string()))
            .collect()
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

/// The source whose series `tree` answers with, labels unchanged except for the metric name, and
/// whether the tree can drop some of them. `None` when a result can have other labels.
pub fn result_series_source(tree: &NativeTree) -> Option<(usize, bool)> {
    let mut node = tree.root();
    let mut drops_series = false;
    loop {
        node = match &node.expr {
            NativeExpr::Input(input) => return Some((input.source_index, drops_series)),
            NativeExpr::Instant { input, .. }
            | NativeExpr::Timestamp { input }
            | NativeExpr::ParameterizedMap { input, .. }
            | NativeExpr::Window { input, .. }
            | NativeExpr::ParameterizedWindow { input, .. } => input,
            NativeExpr::Map { input, op }
                if !op.ops.iter().any(|op| matches!(op, MapOp::Label(_))) =>
            {
                input
            }
            NativeExpr::Set { left, op, .. } if op.op != SetOp::Or => {
                drops_series = true;
                left
            }
            NativeExpr::Binary {
                left,
                right,
                matching,
            } => {
                let scalars = (
                    left.output.samples().is_none(),
                    right.output.samples().is_none(),
                );
                let fills = matching.fill != FillValues::default();
                match (scalars, &matching.cardinality) {
                    ((true, true), _) => return None,
                    ((true, false), _) => {
                        drops_series |= !matching.drops_metric_name();
                        right
                    }
                    ((false, true), _) => {
                        drops_series |= !matching.drops_metric_name();
                        left
                    }
                    // A grouped match without copied labels answers with the "many" series.
                    (_, Cardinality::ManyToOne(include)) if include.is_empty() && !fills => {
                        drops_series = true;
                        left
                    }
                    (_, Cardinality::OneToMany(include)) if include.is_empty() && !fills => {
                        drops_series = true;
                        right
                    }
                    _ => return None,
                }
            }
            _ => return None,
        };
    }
}

/// The labels a vector operation reads from its left and right operands, when it must answer
/// `output` and the "many" side may hold any labels.
pub fn matching_label_demands(
    matching: &BinaryMatching,
    output: &LabelDemand,
) -> (LabelDemand, LabelDemand) {
    let none = LabelDemand::none();
    // A fill value takes the place of the missing series, so the result has the labels of either.
    let fills = matching.fill != FillValues::default();
    match &matching.labels {
        MatchingLabels::On(on) => {
            let one = none.with(on);
            match &matching.cardinality {
                Cardinality::OneToOne => (one.clone(), one),
                Cardinality::ManyToOne(include) => (output.with(on), one.with(include)),
                Cardinality::OneToMany(include) => (one.with(include), output.with(on)),
            }
        }
        MatchingLabels::Ignoring(ignored) => {
            let many = output.comparing(ignored);
            let one = if fills { output } else { &none }.comparing(ignored);
            match &matching.cardinality {
                Cardinality::OneToOne => (many, one),
                Cardinality::ManyToOne(include) => (many.with(include), one.with(include)),
                Cardinality::OneToMany(include) => (one.with(include), many.with(include)),
            }
        }
    }
}

/// The labels a set operation reads from its left and right operands to answer `output`.
fn set_label_demands(
    op: SetOp,
    labels: &MatchingLabels,
    output: &LabelDemand,
) -> (LabelDemand, LabelDemand) {
    let matched = |demand: &LabelDemand| match labels {
        MatchingLabels::On(on) => demand.with(on),
        MatchingLabels::Ignoring(ignored) => demand.comparing(ignored),
    };
    let right = match op {
        SetOp::And | SetOp::Unless => &LabelDemand::none(),
        SetOp::Or => output,
    };
    (matched(output), matched(right))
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
            NativeExpr::Window { input, op }
            | NativeExpr::ParameterizedWindow { input, op, .. } => {
                // `rate` and `increase` choose their kernel by this label.
                let temporality = op
                    .function
                    .delta_temporality_kernel(op.window.range_ms)
                    .map(|_| OTLP_AGGREGATION_TEMPORALITY_LABEL);
                let demand = demand.with_names(temporality);
                // The window merges the series that share a label set itself.
                match unifies_its_own_contributions(input, self.source_tags, self.source_metrics) {
                    Some(false) => demand.comparing(&[]),
                    _ => demand,
                }
            }
            NativeExpr::Map { op, .. } => {
                let mut demand = demand.clone();
                for op in op.ops.iter().rev() {
                    if let MapOp::Label(rewrite) = op {
                        // `label_replace` keeps the destination when its expression does not match.
                        demand = demand.with_names(rewrite.source_labels());
                        let destination = rewrite.destination();
                        if is_stand_in(destination) {
                            demand = LabelDemand::All;
                        } else if demand.compares() {
                            demand = demand.with_names([destination]);
                        }
                    }
                }
                demand
            }
            NativeExpr::Aggregate { op, .. } | NativeExpr::ParameterizedAggregate { op, .. } => {
                grouping_demand(&op.group, demand)
            }
            NativeExpr::Vector { op, .. } => match op {
                // `absent` takes its labels from the matchers.
                BoundVectorOp::Absent { .. } => LabelDemand::none(),
                BoundVectorOp::CountValues { label, group } => {
                    grouping_demand(group, &demand.with(std::slice::from_ref(label)))
                }
                BoundVectorOp::Sort(_) => demand.clone(),
                BoundVectorOp::Histogram(_) => bucket_demand(demand),
                // These order series by their labels.
                BoundVectorOp::TopK { .. }
                | BoundVectorOp::LimitK { .. }
                | BoundVectorOp::LimitRatio { .. } => LabelDemand::All,
            },
            NativeExpr::ParameterizedTopK { .. } => LabelDemand::All,
            NativeExpr::ParameterizedHistogram { .. } => bucket_demand(demand),
            NativeExpr::Merge { .. } => demand.comparing(&[]),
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
                        // Two results with one label set are an error.
                        match keeps_apart {
                            true => matching_label_demands(matching, demand),
                            false => matching_label_demands(matching, &demand.comparing(&[])),
                        }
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
        !include
            .iter()
            .any(|label| tags.iter().any(|tag| tag == label.as_ref()))
            && (!matching.drops_metric_name()
                || metadata_labels_keep_series_apart(many, self.source_tags, self.source_metrics))
    }
}

/// The labels an aggregate reads to answer `output`.
fn grouping_demand(group: &Grouping, output: &LabelDemand) -> LabelDemand {
    match group {
        Grouping::By(labels) => LabelDemand::only(labels),
        Grouping::Without(labels) => output.comparing(labels),
    }
}

/// The labels a classic histogram function reads to answer `output`. It groups the buckets by all
/// their labels but one.
fn bucket_demand(output: &LabelDemand) -> LabelDemand {
    output.comparing(&[]).with_names([BUCKET_LABEL])
}
