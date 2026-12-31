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

//! Segmenting a native tree, so each per-series prefix runs where its input is read.
//!
//! A tree that reads across series runs in one partition. Its per-series prefixes are cut out as
//! [`FusedSeries`] nodes of their own so they keep their scan partitions: `cut_as_segment` decides
//! what is cut, [`cut_segments`] rewrites the tree into one segment per cut, and [`segment_tree`]
//! builds the nodes.
//!
//! Output columns are the planner's answer, read through [`OutputTags`], [`FieldNames`] and
//! [`RootSchema`].

use std::sync::Arc;

use common_query::native_histogram::native_histogram_value_type;
use common_query::series_frame::frame_schema_with;
use common_telemetry::warn;
use datafusion::arrow::datatypes::{DataType as ArrowDataType, Field, TimeUnit as ArrowTimeUnit};
use datafusion::common::{DFSchema, DFSchemaRef, TableReference};
use datafusion::error::DataFusionError;
use datafusion::logical_expr::{Extension, LogicalPlan, Union};
use datatypes::data_type::DataType as _;
use datatypes::series::SeriesOrdering;
use datatypes::series::frame::{FrameLabelMode, SeriesFrameDeclaration};
use datatypes::series::time::EvalGrid;

use crate::extension_plan::{
    FieldKind, FusedOutputFormat, FusedSeries, FusedSeriesBinding, InputLocality, RawSeriesSource,
    RowSeriesSource, input_locality, matching_operands_drop_key, tree_source_fields,
};
use crate::native::plan::isolated_candidate_ranking;
use crate::native::plan::native_tree_supported;
use crate::native::plan::{
    AggregateStage, BoundInput, Grouping, InstantValue, METRIC_NAME, MapOp, NativeExpr, NativeNode,
    NativeTree, NativeType, fused_output_tags, map_writes_only_fresh_ordinary_labels,
    pointwise_input, reads_across_series, samples_side,
};
use crate::vector_match::MatchingLabels;

/// The planner's output tag columns for a node, given each source's tag columns.
pub type OutputTags = fn(&NativeNode, &[Vec<String>]) -> Option<Vec<String>>;

/// The planner's value column names for the compiled `fields` of a statement's expression.
pub type FieldNames = fn(&str, &[String]) -> Vec<String>;

/// The planner's row schema for a statement root over `promql`, or `None` when its columns cannot
/// be named once.
pub type RootSchema = fn(&str, &NativeTree, &[Vec<String>], &str, FieldKind) -> Option<DFSchemaRef>;

/// Whether `node` is an instant or window operation directly over one input leaf.
fn pointwise_leaf(node: &NativeNode) -> bool {
    match &node.expr {
        NativeExpr::Instant { input, .. } | NativeExpr::Window { input, .. } => {
            matches!(input.expr, NativeExpr::Input(_))
        }
        _ => false,
    }
}

/// Whether `node` evaluates each series on its own, directly over a scan, so one partitioned
/// execution is one answer.
pub fn pointwise_operand(node: &NativeNode) -> bool {
    pointwise_leaf(node)
        || pointwise_input(&node.expr, |_, child| child.is_data_free())
            .is_some_and(|(_, input)| pointwise_operand(input))
}

/// A whole statement uses the direct frame producer. Otherwise each cut replaces the
/// corresponding selector occurrence in `frontend`, keeping source indices stable.
pub struct RegionalPlacement {
    frontend: Option<NativeTree>,
    cuts: Vec<RegionalCut>,
    state_cuts: Vec<RegionalStateCut>,
    regional_pair: bool,
}

/// One per-series prefix cut out as a regional producer.
struct RegionalCut {
    /// The selector occurrence the producer reads.
    source: usize,
    /// The prefix as the region evaluates it.
    node: NativeNode,
    /// The global ranking a statement that composes the candidate with another operand keeps over
    /// the frame this producer publishes.
    ///
    /// The region ranks the whole series it reads and this stage ranks the frames it publishes, so
    /// the candidate's one consumer is the ranking a caller proves it by. Without it the statement
    /// itself ranks that frame: a tree over one source reads exactly one frame, so the ranking that
    /// consumes the candidate there is the statement's own node.
    ranking: Option<NativeNode>,
}

/// An aggregate subtree whose `Partial` half runs where its input is read and whose `Final` half
/// folds the state that producer exports.
///
/// The subtree stays a frontend node: the `Final` above the exchange folds every contribution of a
/// group before the parent reads it, so the parent sees `node`'s own output as an evaluated frame -
/// the aggregate's answer, not the state - and a per-series sibling can be cut in the same tree.
pub struct RegionalStateCut {
    /// The selector occurrence the producer reads.
    pub source: usize,
    /// The subtree as the statement wrote it, whose output the frame publishes.
    pub node: NativeNode,
    /// The half that folds the rows its producer reads into aggregate state.
    pub partial: NativeTree,
    /// The half that folds that state, publishing `node`'s output.
    pub final_tree: NativeTree,
    /// Whether the regions run `partial`: a region holds every series whole, so its `Partial` folds
    /// complete contributions of those series. A group gathers series from several regions, so the
    /// frontend `Final` still folds every region's state for it. Otherwise both halves run above
    /// the source that reconciles the series' fragments, where the `Partial` reads whole series
    /// again.
    pub region_local: bool,
}

/// What one selector occurrence proved for regional placement.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct SelectorRoute {
    /// Every series of the scan stays complete inside one region.
    pub whole_series: bool,
    /// The logical tags keep series distinct after a metadata drop.
    pub keys_survive_metadata_drop: bool,
    /// The scan's table and physical partition keys when the complete route keeps equal
    /// partition keys in one region.
    pub colocation: Option<ColocationRoute>,
    /// The occurrence is a typed empty input rather than a scan: it reads no rows, so it has
    /// neither a prefix to place nor a source to fold a `Partial` above.
    pub typed_empty: bool,
    /// The occurrence's producer is one named metric's bare scan, the producer a ranking candidate
    /// stands on. A discovered selector answers one frame per member instead, so a cut of it is a
    /// `Union` that no single region ranks.
    pub named_bare_scan: bool,
}

/// The table and physical partition keys a proven complete route routes its rows by.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ColocationRoute {
    pub table_id: u32,
    pub partition_keys: Arc<[String]>,
}

/// A vector match whose matching key determines every routing key of its scans and whose
/// operands and result keep them unchanged.
#[derive(Clone, Debug)]
pub struct RegionalBinaryPair {
    preserved: Arc<[String]>,
}

impl RegionalBinaryPair {
    /// Whether the match determines `label` and keeps it unchanged in both operands and its result.
    pub fn preserves(&self, label: &str) -> bool {
        self.preserved
            .iter()
            .any(|candidate| candidate.as_str() == label)
    }
}

/// The regional match over `root`, when it pairs two vectors. `source_tags` gives each source
/// index the labels its series carry. The result lists the labels that the matching signature
/// determines, both operands and the result keep unchanged, and both operands' scans carry.
pub fn build_regional_binary_pair(
    root: &NativeNode,
    source_tags: &[Vec<String>],
) -> Option<RegionalBinaryPair> {
    if root.output_field_kind(Some(FieldKind::Float)) != Some(FieldKind::Float) {
        return None;
    }
    let node = regional_match_node(root, source_tags)?;
    let NativeExpr::Binary {
        left,
        right,
        matching,
    } = &node.expr
    else {
        return None;
    };
    let left_tags = fused_output_tags(left, source_tags)?;
    let right_tags = fused_output_tags(right, source_tags)?;
    let output_tags = fused_output_tags(node, source_tags)?;
    let root_tags = fused_output_tags(root, source_tags)?;
    let left_inputs = left.inputs();
    let right_inputs = right.inputs();
    let source_carries = |label: &str| {
        !left_inputs.is_empty()
            && !right_inputs.is_empty()
            && left_inputs.iter().chain(&right_inputs).all(|input| {
                source_tags
                    .get(input.source_index)
                    .is_some_and(|tags| tags.iter().any(|tag| tag.as_str() == label))
            })
    };
    let preserved = output_tags
        .into_iter()
        .filter(|label| {
            matching_preserves_label(&matching.labels, label)
                && left_tags.contains(label)
                && right_tags.contains(label)
                && root_tags.contains(label)
                && source_carries(label)
        })
        .collect::<Vec<_>>();
    Some(RegionalBinaryPair {
        preserved: preserved.into(),
    })
}

/// The vector child a pointwise wrapper passes through, judging only the wrapper shape.
fn wrapper_input(expr: &NativeExpr) -> Option<&NativeNode> {
    pointwise_input(expr, |_, child| child.is_data_free()).map(|(_, input)| input)
}

/// The vector child a pointwise wrapper passes through, when the wrapper is eligible to sit above
/// a regional pair. `source_tags` gives the labels each source carries.
fn regional_wrapper_input<'a>(
    expr: &'a NativeExpr,
    source_tags: &[Vec<String>],
) -> Option<&'a NativeNode> {
    match expr {
        NativeExpr::Map { input, op } => {
            let eligible = op.ops.iter().all(|op| matches!(op, MapOp::Math(_)))
                || map_writes_only_fresh_ordinary_labels(input, op, source_tags);
            eligible.then_some(input.as_ref())
        }
        _ => wrapper_input(expr),
    }
}

/// The vector match `node` carries, looking through pointwise wrappers that keep existing labels.
fn regional_match_node<'a>(
    node: &'a NativeNode,
    source_tags: &[Vec<String>],
) -> Option<&'a NativeNode> {
    match &node.expr {
        NativeExpr::Binary { left, right, .. }
            if left.output.samples().is_some() && right.output.samples().is_some() =>
        {
            Some(node)
        }
        expr => regional_match_node(regional_wrapper_input(expr, source_tags)?, source_tags),
    }
}

fn matching_preserves_label(matching: &MatchingLabels, label: &str) -> bool {
    match matching {
        MatchingLabels::On(names) => names.iter().any(|name| name.as_ref() == label),
        MatchingLabels::Ignoring(ignored) => {
            label != METRIC_NAME && !ignored.iter().any(|name| name.as_ref() == label)
        }
    }
}

/// Whether both children are per-source prefixes of one proven route, and the match determines
/// and keeps every physical partition key of that route. A match group then shares those key
/// values and so one region.
fn regional_binary_pair_placement(
    node: &NativeNode,
    children: &[(NativeNode, Placement)],
    routes: &[SelectorRoute],
    source_tags: &[Vec<String>],
) -> Option<usize> {
    let [left, right] = children else {
        return None;
    };
    let (Placement::Evaluated(left_prefix), Placement::Evaluated(right_prefix)) = (left.1, right.1)
    else {
        return None;
    };
    if left_prefix.boundary != 0 || right_prefix.boundary != 0 || !independent_scan_pair(node) {
        return None;
    }
    let (Some(left_route), Some(right_route)) = (
        routes.get(left_prefix.source),
        routes.get(right_prefix.source),
    ) else {
        return None;
    };
    let (Some(left_colocation), Some(right_colocation)) =
        (&left_route.colocation, &right_route.colocation)
    else {
        return None;
    };
    // A match on labels dropped by either operand must route the evaluated frames, not the
    // raw scans. Fusing that pair would gather both scans into one partition.
    if left_colocation != right_colocation || matching_operands_drop_key(node) {
        return None;
    }
    let pair = build_regional_binary_pair(node, source_tags)?;
    left_colocation
        .partition_keys
        .iter()
        .all(|key| pair.preserves(key))
        .then_some(left_prefix.source)
}

/// A route-proven per-series prefix over one scan whose cut has not been placed yet: the prefix
/// may still be cut at this node or on the chain below it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct EvaluatedPrefix {
    /// The scan the prefix reads.
    source: usize,
    /// The fewest grid points any legal cut on the prefix has on its output grid so far.
    points: u64,
    /// Chain steps below this node's own root where that cut stands; `0` for this node itself.
    boundary: u64,
}

impl EvaluatedPrefix {
    /// The prefix a pointwise node continues: a boundary at the child's own top moves up to this
    /// node, which keeps the grid, and one below it stays where it is.
    fn continued(self) -> Self {
        let boundary = if self.boundary == 0 {
            0
        } else {
            self.boundary + 1
        };
        Self { boundary, ..self }
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Placement {
    DataFree,
    Raw(usize),
    Evaluated(EvaluatedPrefix),
    RegionalBinaryPair(usize),
    NotRegionLocal,
}

fn keys_survive(routes: &[SelectorRoute], source: usize) -> bool {
    routes
        .get(source)
        .is_some_and(|route| route.keys_survive_metadata_drop)
}

/// The prefix a node on an evaluated grid starts, with the boundary at its own output grid.
fn placed_prefix(node: &NativeNode, source: usize) -> Placement {
    node.output
        .grid()
        .map_or(Placement::NotRegionLocal, |grid| {
            Placement::Evaluated(EvaluatedPrefix {
                source,
                points: grid.spec().len,
                boundary: 0,
            })
        })
}

/// Keeps a pointwise operation in a region prefix only while the scan's keys keep the output
/// identities distinct. A value that reads no source has no stored identity to fold.
fn identity_preserving_placement(
    placement: Placement,
    node: &NativeNode,
    routes: &[SelectorRoute],
    source_tags: &[Vec<String>],
) -> Placement {
    match placement {
        Placement::DataFree => Placement::DataFree,
        Placement::Evaluated(prefix) if keys_survive(routes, prefix.source) => {
            Placement::Evaluated(prefix.continued())
        }
        Placement::RegionalBinaryPair(source)
            if routes
                .get(source)
                .and_then(|route| route.colocation.as_ref())
                .is_some_and(|colocation| {
                    fused_output_tags(node, source_tags).is_some_and(|tags| {
                        colocation
                            .partition_keys
                            .iter()
                            .all(|key| tags.contains(key))
                    })
                }) =>
        {
            placement
        }
        _ => Placement::NotRegionLocal,
    }
}

/// Whether a candidate ranking over `node` ranks float samples. `topk` and `bottomk` rank floats
/// and skip native histograms, so a histogram-valued ranking stays a whole-vector operation on the
/// frontend.
fn ranks_floats(node: &NativeNode, kind: FieldKind) -> bool {
    node.output_field_kind(Some(kind)) == Some(FieldKind::Float)
}

/// The prefix a node continues without changing the grid or the keys it carries.
fn continued_placement(placement: Placement) -> Placement {
    match placement {
        Placement::Evaluated(prefix) => Placement::Evaluated(prefix.continued()),
        other => other,
    }
}

/// The child a placed per-series prefix continues through.
fn chain_child_mut(node: &mut NativeNode) -> &mut NativeNode {
    match &mut node.expr {
        NativeExpr::Window { input, .. }
        | NativeExpr::Map { input, .. }
        | NativeExpr::Timestamp { input }
        | NativeExpr::ParameterizedMap { input, .. } => input,
        NativeExpr::Binary { left, right, .. } => match samples_side(&left.output, &right.output) {
            Some(0) => left,
            Some(1) => right,
            _ => panic!("a placed boundary lies on the per-series chain"),
        },
        _ => panic!("a placed boundary lies on the per-series chain"),
    }
}

/// Splits `node` at the chosen boundary `depth` chain steps below its root: the subtree there is
/// cut out as a producer and the nodes above it read its frames.
fn split_boundary(mut node: NativeNode, depth: u64, source: usize) -> (NativeNode, NativeNode) {
    let mut cursor = &mut node;
    for _ in 0..depth {
        cursor = chain_child_mut(cursor);
    }
    let input = frame_input(source, &cursor.output);
    let cut = std::mem::replace(cursor, input);
    (node, cut)
}

/// Places safe per-series prefixes of a float or native histogram tree on regions. A canonical
/// merge stays on the frontend. `routes` and `source_tags` are indexed by selector occurrence;
/// runtime tags include `__name__` for a named scan. `kind` describes the input fields.
/// `allow_candidates` admits a fixed-`k` `topk` or `bottomk` over a placed per-series float
/// prefix as a candidate: the region ranks its own whole series and the frontend keeps the same
/// ranking over the frames it publishes. The candidate proves that from its own source's route,
/// which must be one named bare scan, so the other operands of the statement place as they would
/// without it. Returns `None` if there is no safe export; construction failures are errors.
///
/// A subquery window over a per-series prefix joins the prefix when a region may run the window, so
/// a chain of them cuts at the node whose output grid has the fewest grid points per series.
///
/// An aggregate subtree over one source is cut as a state boundary instead: a `Partial` fold runs
/// where its series are read and the frontend `Final` folds its state, so a fold shared with a
/// per-series operand stays one stage of the statement rather than an execution of its own. A route
/// that does not prove every series whole keeps the same boundary, but runs both halves above the
/// source that reconciles a series' fragments: the region's scan alone cannot fold a series it holds
/// only part of. A fold the split refuses keeps the node the statement compiled, so the subtrees
/// below it may still be cut.
pub fn regional_placement(
    tree: &NativeTree,
    routes: &[SelectorRoute],
    kind: FieldKind,
    source_tags: &[Vec<String>],
    allow_candidates: bool,
) -> datafusion::common::Result<Option<RegionalPlacement>> {
    let mut sources = Vec::new();
    collect_segment_inputs(tree.root(), &mut sources);
    let mut placement_fold = PlacementFold {
        kind,
        routes,
        source_tags,
        cuts: Vec::new(),
        state_cuts: Vec::new(),
        several_sources: sources.len() > 1,
    };
    let pair_node = (kind == FieldKind::Float)
        .then(|| regional_match_node(tree.root(), source_tags))
        .flatten();
    let (root, placement) = placement_fold.fold(tree.root(), pair_node, allow_candidates);
    let PlacementFold {
        mut cuts,
        state_cuts,
        ..
    } = placement_fold;
    let root = match placement {
        // The `Final` of a state boundary keeps every node above it in the frontend.
        _ if !state_cuts.is_empty() => root,
        Placement::Evaluated(prefix) if prefix.boundary == 0 => {
            return Ok(Some(RegionalPlacement {
                frontend: None,
                cuts,
                state_cuts,
                regional_pair: false,
            }));
        }
        // A boundary inside the root keeps the nodes above it in the frontend.
        Placement::Evaluated(prefix) => {
            let (frontend, cut) = split_boundary(root, prefix.boundary, prefix.source);
            cuts.push(RegionalCut {
                source: prefix.source,
                node: cut,
                ranking: None,
            });
            frontend
        }
        Placement::RegionalBinaryPair(_) => {
            return Ok(Some(RegionalPlacement {
                frontend: None,
                cuts,
                state_cuts,
                regional_pair: true,
            }));
        }
        _ if cuts.is_empty() => return Ok(None),
        _ => root,
    };
    let frontend = NativeTree::try_new(root).map_err(|error| {
        DataFusionError::Context(
            "cannot rebuild the frontend tree after regional placement".to_string(),
            Box::new(error),
        )
    })?;
    Ok(Some(RegionalPlacement {
        frontend: Some(frontend),
        cuts,
        state_cuts,
        regional_pair: false,
    }))
}

/// The state one [`regional_placement`] fold carries through a tree: the per-source facts it reads,
/// the cuts it decides, and the stage rules this statement admits.
struct PlacementFold<'a> {
    kind: FieldKind,
    routes: &'a [SelectorRoute],
    source_tags: &'a [Vec<String>],
    cuts: Vec<RegionalCut>,
    state_cuts: Vec<RegionalStateCut>,
    /// Whether the statement reads more than one source.
    ///
    /// A tree over one source is split at its statement root, so a state boundary only adds one
    /// where a fold sits under a composition some other operand shares; and that root reads the one
    /// frame a cut replaces, so a ranking of it there is the candidate's own consumer rather than a
    /// stage of its own.
    several_sources: bool,
}

impl PlacementFold<'_> {
    /// Folds `node` with room for the deep trees a statement compiles.
    fn fold(
        &mut self,
        node: &NativeNode,
        pair_node: Option<&NativeNode>,
        allow_candidates: bool,
    ) -> (NativeNode, Placement) {
        stacker::maybe_grow(256 * 1024, 4 * 1024 * 1024, || {
            self.fold_within_stack(node, pair_node, allow_candidates)
        })
    }

    fn fold_within_stack(
        &mut self,
        node: &NativeNode,
        pair_node: Option<&NativeNode>,
        allow_candidates: bool,
    ) -> (NativeNode, Placement) {
        let kind = self.kind;
        if kind == FieldKind::Float
            && self.several_sources
            && let Some(cut) = fold_state(node, self.routes)
        {
            // The frontend folds this subtree's state, so the statement above reads its evaluated
            // answer: nothing above this node can run in a region.
            let frame = frame_input(cut.source, &node.output);
            self.state_cuts.push(cut);
            return (frame, Placement::NotRegionLocal);
        }
        let child_candidates = allow_candidates
            && !matches!(
                &node.expr,
                NativeExpr::Window { op, .. } | NativeExpr::ParameterizedWindow { op, .. }
                    if op.input_grid.is_some()
            );
        let children = node
            .expr
            .children()
            .into_iter()
            .map(|child| self.fold(child, pair_node, child_candidates))
            .collect::<Vec<_>>();
        // A fixed-`k` ranking over a placed prefix runs where the prefix is read: a region ranks
        // the whole series it holds there, so a ranking of the frames it publishes keeps the
        // statement's ranking. Only a source whose producer is one named bare scan can carry that:
        // a discovered selector's producer answers one frame per member, which no single region
        // ranks, so its prefix stays a cut and the statement ranks the frames above it.
        let candidate_source = match children.as_slice() {
            [(_, Placement::Evaluated(prefix))] if prefix.boundary == 0 => Some(prefix.source),
            _ => None,
        };
        if allow_candidates
            && isolated_candidate_ranking(node)
            && ranks_floats(node, kind)
            && let Some(source) = candidate_source
            && self
                .routes
                .get(source)
                .is_some_and(|route| route.named_bare_scan)
        {
            let NativeExpr::Vector { op, .. } = &node.expr else {
                unreachable!("a candidate ranking is a vector operation");
            };
            let (child, _) = children
                .into_iter()
                .next()
                .expect("a candidate ranking reads one input");
            let candidate = NativeNode {
                expr: node.expr.with_children(vec![child]),
                output: node.output.clone(),
            };
            let frame = frame_input(source, &node.output);
            // A statement that composes the ranking with another operand reads more than one
            // frame, so the ranking the candidate is proved by has to be a stage of its own.
            let ranking = self.several_sources.then(|| NativeNode {
                expr: NativeExpr::Vector {
                    input: Box::new(frame_input(0, &node.output)),
                    op: op.clone(),
                },
                output: node.output.clone(),
            });
            let frontend = if ranking.is_some() {
                frame
            } else {
                NativeNode {
                    expr: NativeExpr::Vector {
                        input: Box::new(frame),
                        op: op.clone(),
                    },
                    output: node.output.clone(),
                }
            };
            self.cuts.push(RegionalCut {
                source,
                node: candidate,
                ranking,
            });
            return (frontend, Placement::NotRegionLocal);
        }
        let child_placement = |index: usize| {
            children
                .get(index)
                .map_or(Placement::NotRegionLocal, |(_, placement)| *placement)
        };
        let regional_pair = if matches!(&node.expr, NativeExpr::Binary { .. })
            && pair_node.is_some_and(|pair| std::ptr::eq(pair, node))
        {
            regional_binary_pair_placement(node, &children, self.routes, self.source_tags)
        } else {
            None
        };
        let placement = match &node.expr {
            NativeExpr::Input(input)
                if self
                    .routes
                    .get(input.source_index)
                    .is_some_and(|route| route.whole_series)
                    && input
                        .output
                        .samples()
                        .is_some_and(|schema| schema.eval_grid.is_none()) =>
            {
                Placement::Raw(input.source_index)
            }
            NativeExpr::Scalar(_) | NativeExpr::EvalTime { .. } => Placement::DataFree,
            NativeExpr::Binary { .. } | NativeExpr::VectorOf { .. }
                if children
                    .iter()
                    .all(|(_, placement)| *placement == Placement::DataFree) =>
            {
                Placement::DataFree
            }
            NativeExpr::Instant { op, .. } => match children[0].1 {
                Placement::Raw(source) if op.value != InstantValue::InfoTimestamp => {
                    if op.value != InstantValue::Timestamp || keys_survive(self.routes, source) {
                        placed_prefix(node, source)
                    } else {
                        Placement::NotRegionLocal
                    }
                }
                _ => Placement::NotRegionLocal,
            },
            // A histogram range window that records warnings and infos does so through the
            // process-local annotation collector; keep it where the response reads that collector.
            NativeExpr::Window { op, .. }
                if kind == FieldKind::Histogram && op.function.records_histogram_annotations() =>
            {
                Placement::NotRegionLocal
            }
            NativeExpr::Window { op, .. } if op.input_grid.is_none() => match children[0].1 {
                Placement::Raw(source)
                    if !op.function.drops_metric_name() || keys_survive(self.routes, source) =>
                {
                    placed_prefix(node, source)
                }
                _ => Placement::NotRegionLocal,
            },
            // A subquery window over an open per-series prefix stays with it when the region may run
            // the window. `points` is the fewest grid points on any legal cut's output grid below:
            // a window whose output grid has no more grid points moves the cut up to itself, tie
            // included, and a wider output grid leaves the boundary where it is.
            NativeExpr::Window { op, .. } => match children[0].1 {
                Placement::Evaluated(prefix)
                    if region_local_segment(node)
                        && (!op.function.drops_metric_name()
                            || keys_survive(self.routes, prefix.source)) =>
                {
                    if op.output_grid.spec().len <= prefix.points {
                        placed_prefix(node, prefix.source)
                    } else {
                        Placement::Evaluated(EvaluatedPrefix {
                            boundary: prefix.boundary + 1,
                            ..prefix
                        })
                    }
                }
                _ => Placement::NotRegionLocal,
            },
            // A label rewrite that writes a carried or metadata label can collapse two series onto
            // one canonical label set, so the canonical boundary that judges that overlap stays
            // above it. Histogram maps drop metadata labels, so the remaining keys must be unique.
            NativeExpr::Map { input, op } => {
                let child = child_placement(0);
                if op
                    .ops
                    .iter()
                    .all(|op| matches!(op, MapOp::Math(_) | MapOp::Histogram(_)))
                    || (matches!(
                        child,
                        Placement::Evaluated(_) | Placement::RegionalBinaryPair(_)
                    ) && map_writes_only_fresh_ordinary_labels(input, op, self.source_tags))
                {
                    identity_preserving_placement(child, node, self.routes, self.source_tags)
                } else {
                    Placement::NotRegionLocal
                }
            }
            NativeExpr::Timestamp { .. } => identity_preserving_placement(
                child_placement(0),
                node,
                self.routes,
                self.source_tags,
            ),
            NativeExpr::ParameterizedMap { parameters, .. }
                if parameters
                    .iter()
                    .enumerate()
                    .all(|(index, _)| child_placement(index + 1) == Placement::DataFree) =>
            {
                identity_preserving_placement(
                    child_placement(0),
                    node,
                    self.routes,
                    self.source_tags,
                )
            }
            NativeExpr::Binary { .. } if regional_pair.is_some() => {
                Placement::RegionalBinaryPair(regional_pair.unwrap_or_default())
            }
            // An operator with no histogram form drops a histogram operand, and the binary records
            // that in the process that runs it; keep the binary on the frontend and cut its safe
            // operands.
            NativeExpr::Binary { left, right, .. }
                if left.output_field_kind(Some(kind)) == Some(FieldKind::Histogram)
                    || right.output_field_kind(Some(kind)) == Some(FieldKind::Histogram) =>
            {
                Placement::NotRegionLocal
            }
            NativeExpr::Binary { matching, .. }
                if !matching.op.is_comparison() || matching.return_bool =>
            {
                match pointwise_input(&node.expr, |index, _| {
                    child_placement(index) == Placement::DataFree
                }) {
                    Some((index, _)) => identity_preserving_placement(
                        child_placement(index),
                        node,
                        self.routes,
                        self.source_tags,
                    ),
                    None => Placement::NotRegionLocal,
                }
            }
            expr if exportable(node) => pointwise_input(expr, |index, _| {
                child_placement(index) == Placement::DataFree
            })
            .map_or(Placement::NotRegionLocal, |(index, _)| {
                continued_placement(child_placement(index))
            }),
            _ => Placement::NotRegionLocal,
        };
        let children = children
            .into_iter()
            .map(|(child, location)| {
                // A raw source alone never crosses an evaluated boundary: only a parent that
                // cannot take the prefix commits its cut, independently for each input.
                if placement == Placement::NotRegionLocal
                    && let Placement::Evaluated(prefix) = location
                {
                    let (frontend, cut) = split_boundary(child, prefix.boundary, prefix.source);
                    self.cuts.push(RegionalCut {
                        source: prefix.source,
                        node: cut,
                        ranking: None,
                    });
                    frontend
                } else {
                    child
                }
            })
            .collect();
        (
            NativeNode {
                expr: node.expr.with_children(children),
                output: node.output.clone(),
            },
            placement,
        )
    }
}

/// The selector occurrence a node folds across series, when it folds one subtree over one source.
fn fold_source(node: &NativeNode) -> Option<usize> {
    if !exportable(node)
        || !node.any(&|candidate| {
            matches!(&candidate.expr, NativeExpr::Aggregate { op, .. }
                if op.stage == AggregateStage::Complete)
        })
    {
        return None;
    }
    let mut sources = Vec::new();
    collect_segment_inputs(node, &mut sources);
    let [source] = sources.as_slice() else {
        return None;
    };
    Some(*source)
}

/// The state boundary `node`'s fold becomes, reading the routes of the one selector occurrence it
/// folds.
///
/// The split's own admission decides the shape: it refuses a fold that is not `Complete`, a
/// `quantile`, an aggregate above an aggregate, and a prefix that is not one series at a time. Such
/// a fold keeps the node the statement compiled, so the subtrees below it may still be cut. A fold
/// over a typed empty input keeps it too: the input reads no rows, so a `Partial` above it would
/// have no source to run on.
///
/// A fold grouping by the metric name is refused: a bare scan answers the name as the binding's
/// metric rather than as a column, so the group label could not be carried by the exported state.
fn fold_state(node: &NativeNode, routes: &[SelectorRoute]) -> Option<RegionalStateCut> {
    let source = fold_source(node)?;
    if routes.get(source).is_some_and(|route| route.typed_empty) {
        return None;
    }
    let trees = match crate::native::split::split(node) {
        Ok(Some(split)) => split.into_trees().ok()?,
        _ => return None,
    };
    let NativeExpr::Aggregate { op, .. } = &trees.partial.root().expr else {
        return None;
    };
    if op.stage != AggregateStage::Partial || !native_tree_supported(&trees.partial) {
        return None;
    }
    if matches!(&op.group, Grouping::By(labels)
        if labels.iter().any(|label| label.as_ref() == METRIC_NAME))
    {
        return None;
    }
    Some(RegionalStateCut {
        source,
        node: node.clone(),
        partial: trees.partial,
        final_tree: trees.final_tree,
        region_local: routes.get(source).is_some_and(|route| route.whole_series),
    })
}

pub fn independent_scan_pair(root: &NativeNode) -> bool {
    match &root.expr {
        NativeExpr::Binary { left, right, .. }
            if left.output.samples().is_some() && right.output.samples().is_some() =>
        {
            scan_operand(left) && scan_operand(right)
        }
        NativeExpr::Set { left, right, .. } => scan_operand(left) && scan_operand(right),
        NativeExpr::Info { base, info, .. } => pointwise_operand(base) && pointwise_operand(info),
        expr => wrapper_input(expr).is_some_and(independent_scan_pair),
    }
}

fn scan_operand(node: &NativeNode) -> bool {
    pointwise_operand(node) || independent_scan_pair(node)
}

/// Whether `node` answers an evaluated vector, the only thing a segment boundary carries.
fn exportable(node: &NativeNode) -> bool {
    node.output
        .samples()
        .is_some_and(|schema| schema.eval_grid.is_some())
}

/// Whether `node` is a window over an evaluated input (a subquery).
fn evaluated_input_window(node: &NativeNode) -> bool {
    matches!(&node.expr, NativeExpr::Window { op, .. } if op.input_grid.is_some())
}

/// Whether `segment_tree` may cut `node`: the shapes the caller asks for a placement of.
///
/// A gathering root is [`InputLocality::SinglePartition`] and a subquery window answers per series
/// on a grid of its own. Placing either gathers its scan, so cutting a per-series prefix out of it
/// keeps that scan where it is read; [`cut_as_segment`] decides which prefixes those are. A
/// partition-local node that cannot run inside a region is placed for the same reason.
///
/// A match is not one of them: [`InputLocality::MatchingLocal`] says the router below brings the two
/// sides of each pairing together, so the node above the match runs in the match's own segment
/// instead of a stage of its own.
fn segmentable(node: &NativeNode) -> bool {
    if evaluated_input_window(node) {
        return true;
    }
    match input_locality(node) {
        InputLocality::SinglePartition => true,
        InputLocality::MatchingLocal(_) => false,
        InputLocality::PartitionLocal => !region_local_segment(node),
    }
}

/// Whether the operators of `node` can run on each region's partitions, whatever input a segment
/// over it reads. Shared by `segment_tree` and the `FusedSeries` arm of
/// `Categorizer::check_extension_plan`; choosing a bare scan or the inputs' frames is separate.
pub fn region_local_segment(node: &NativeNode) -> bool {
    !reads_across_series(node) || pointwise_operand(node) || independent_scan_pair(node)
}

/// Whether `node` becomes a segment of its own under a parent that must gather.
///
/// Local prefixes, global consumers and canonical merges are cut separately, so a prefix keeps its
/// scan width and every global consumer sees the canonical boundary below it. A pointwise wrapper
/// of a global consumer is cut as well, so it cannot hide that consumer from recursive lowering.
fn cut_as_segment(node: &NativeNode, canonical_segmentation: bool) -> bool {
    // Where the analyzer will not place a subquery window region-locally, the per-series prefix
    // inside it is cut instead.
    if evaluated_input_window(node) && !region_local_segment(node) {
        return false;
    }
    // A subquery window answers per series on its own grid, whatever its locality reports.
    let evaluated_window = evaluated_input_window(node);
    if !exportable(node)
        || matches!(node.expr, NativeExpr::Input(_))
        || (!canonical_segmentation
            && !evaluated_window
            && matches!(input_locality(node), InputLocality::SinglePartition))
    {
        return false;
    }
    if canonical_segmentation && (contains_global_consumer(node) || is_canonical_cut(node)) {
        return true;
    }
    // Data-free subtrees stay with their parent.
    let mut sources = Vec::new();
    collect_segment_inputs(node, &mut sources);
    !sources.is_empty()
}

/// Whether the merge producer's entire prefix can run on each scan partition independently.
pub fn canonical_local_prefix(node: &NativeNode) -> bool {
    match &node.expr {
        NativeExpr::Input(_) => true,
        NativeExpr::Instant { .. } | NativeExpr::Window { .. } => pointwise_leaf(node),
        NativeExpr::Map { input, .. } | NativeExpr::Timestamp { input } => {
            canonical_local_prefix(input)
        }
        NativeExpr::ParameterizedMap {
            input, parameters, ..
        } => canonical_local_prefix(input) && parameters.iter().all(NativeNode::is_data_free),
        NativeExpr::Binary { left, right, .. } => {
            (left.is_data_free() && canonical_local_prefix(right))
                || (right.is_data_free() && canonical_local_prefix(left))
        }
        _ => false,
    }
}

pub fn contains_canonical_merge(node: &NativeNode) -> bool {
    node.any(&|node| matches!(node.expr, NativeExpr::Merge { .. }))
}

pub fn contains_global_consumer(node: &NativeNode) -> bool {
    node.any(&is_global_consumer)
}

/// Whole-vector consumers stay global, but are cut out as evaluated segments so a pointwise parent
/// does not inherit their single-partition placement.
fn is_global_consumer(node: &NativeNode) -> bool {
    matches!(
        node.expr,
        NativeExpr::Aggregate { .. }
            | NativeExpr::ParameterizedAggregate { .. }
            | NativeExpr::ParameterizedHistogram { .. }
            | NativeExpr::Vector { .. }
    ) && matches!(input_locality(node), InputLocality::SinglePartition)
}

/// Whether a subtree can be cut without inheriting its parent's global gather: a local prefix, or
/// a canonical merge that becomes its own routed boundary.
fn is_canonical_cut(node: &NativeNode) -> bool {
    matches!(node.expr, NativeExpr::Merge { .. })
        || !matches!(input_locality(node), InputLocality::SinglePartition)
        || canonical_local_prefix(node)
}

/// One segment: its tree rewritten to its own index space, the scans it reads, and the subtrees cut
/// out of it.
///
/// `FusedSeries` requires dense source indices, so a segment numbers its scans first, in the order
/// it first names them, then its cut subtrees.
pub struct Segment {
    pub node: NativeNode,
    /// Original scan indices, in the order this segment's indices name them.
    pub sources: Vec<usize>,
    /// The subtrees cut out of this segment, each still in the original index space.
    pub cut: Vec<NativeNode>,
}

/// Collects a segment's scans and cut subtrees, without descending into a cut.
fn collect_segment(
    node: &NativeNode,
    sources: &mut Vec<usize>,
    cut: &mut Vec<NativeNode>,
    canonical_segmentation: bool,
) {
    stacker::maybe_grow(256 * 1024, 4 * 1024 * 1024, || {
        collect_segment_within_stack(node, sources, cut, canonical_segmentation)
    })
}

fn collect_segment_within_stack(
    node: &NativeNode,
    sources: &mut Vec<usize>,
    cut: &mut Vec<NativeNode>,
    canonical_segmentation: bool,
) {
    match &node.expr {
        NativeExpr::Input(input) => {
            if !sources.contains(&input.source_index) {
                sources.push(input.source_index);
            }
        }
        expr => {
            for child in expr.children() {
                if cut_as_segment(child, canonical_segmentation) {
                    cut.push(child.clone());
                } else {
                    collect_segment(child, sources, cut, canonical_segmentation);
                }
            }
        }
    }
}

/// Collects every scan input in a selected segment without looking for nested cuts.
fn collect_segment_inputs(node: &NativeNode, sources: &mut Vec<usize>) {
    stacker::maybe_grow(256 * 1024, 4 * 1024 * 1024, || {
        for input in node.inputs() {
            if !sources.contains(&input.source_index) {
                sources.push(input.source_index);
            }
        }
    })
}

/// Rewrites every input leaf in a selected segment to its index in the segment's own space.
fn rewrite_inner_segment(node: &NativeNode, sources: &[usize]) -> NativeNode {
    stacker::maybe_grow(256 * 1024, 4 * 1024 * 1024, || {
        rewrite_inner_segment_within_stack(node, sources)
    })
}

/// Rewrites `node` so the one selector occurrence it reads is its input 0, the index a producer
/// bound to a single source numbers its input.
pub fn reindex_single_source(node: &NativeNode, source: usize) -> NativeNode {
    rewrite_inner_segment(node, &[source])
}

fn rewrite_inner_segment_within_stack(node: &NativeNode, sources: &[usize]) -> NativeNode {
    let expr = match &node.expr {
        NativeExpr::Input(input) => NativeExpr::Input(BoundInput {
            source_index: sources
                .iter()
                .position(|&source| source == input.source_index)
                .expect("the segment collected every scan it reads"),
            output: input.output.clone(),
            ordering: input.ordering,
            time_unit: input.time_unit,
        }),
        expr => expr.with_children(
            expr.children()
                .into_iter()
                .map(|child| rewrite_inner_segment(child, sources))
                .collect(),
        ),
    };
    NativeNode {
        expr,
        output: node.output.clone(),
    }
}

fn frame_input(source_index: usize, output: &NativeType) -> NativeNode {
    NativeNode {
        expr: NativeExpr::Input(BoundInput {
            source_index,
            output: output.clone(),
            ordering: NATIVE_ORDERING,
            time_unit: Default::default(),
        }),
        output: output.clone(),
    }
}

/// Rewrites a segment's tree so every leaf names its index in the segment's own space.
fn rewrite_segment(
    node: &NativeNode,
    sources: &[usize],
    cut_base: usize,
    next_cut: &mut usize,
    canonical_segmentation: bool,
) -> NativeNode {
    stacker::maybe_grow(256 * 1024, 4 * 1024 * 1024, || {
        rewrite_segment_within_stack(node, sources, cut_base, next_cut, canonical_segmentation)
    })
}

fn rewrite_segment_within_stack(
    node: &NativeNode,
    sources: &[usize],
    cut_base: usize,
    next_cut: &mut usize,
    canonical_segmentation: bool,
) -> NativeNode {
    let expr = match &node.expr {
        NativeExpr::Input(input) => NativeExpr::Input(BoundInput {
            source_index: sources
                .iter()
                .position(|&source| source == input.source_index)
                .expect("the segment collected every scan it reads"),
            output: input.output.clone(),
            ordering: input.ordering,
            time_unit: input.time_unit,
        }),
        expr => {
            let children = expr
                .children()
                .into_iter()
                .map(|child| {
                    if cut_as_segment(child, canonical_segmentation) {
                        let index = cut_base + *next_cut;
                        *next_cut += 1;
                        frame_input(index, &child.output)
                    } else {
                        rewrite_segment(child, sources, cut_base, next_cut, canonical_segmentation)
                    }
                })
                .collect::<Vec<_>>();
            expr.with_children(children)
        }
    };
    NativeNode {
        expr,
        output: node.output.clone(),
    }
}

/// Splits `node` into one segment and the subtrees cut out of it.
pub fn cut_segments(node: &NativeNode, canonical_segmentation: bool) -> Segment {
    let mut sources = Vec::new();
    let mut cut = Vec::new();
    collect_segment(node, &mut sources, &mut cut, canonical_segmentation);
    let cut_base = sources.len();
    let mut next_cut = 0;
    let rewritten = rewrite_segment(
        node,
        &sources,
        cut_base,
        &mut next_cut,
        canonical_segmentation,
    );
    Segment {
        node: rewritten,
        sources,
        cut,
    }
}

/// Moves or appends `__name__` to the end of a rows layout's tag list. A scalar root gets no name
/// column.
pub fn with_row_name_column(node: &NativeNode, mut tags: Vec<String>) -> Vec<String> {
    if !matches!(&node.output, NativeType::Samples(_)) {
        return tags;
    }
    if let Some(index) = tags.iter().position(|tag| tag == METRIC_NAME) {
        tags.remove(index);
    }
    tags.push(METRIC_NAME.to_string());
    tags
}

/// The ordering trees are compiled against: the weaker of a native scan's `KeyThenTime` and a
/// two-phase scan's `Contiguous`, since the logical planner cannot tell which a statement gets.
pub const NATIVE_ORDERING: SeriesOrdering = SeriesOrdering::Contiguous;

/// The output schema of a fused node: a non-nullable millisecond time index, one nullable column
/// of `field_kind` per field, then nullable `Utf8` tags. Value columns are named by the caller's
/// [`FieldNames`].
pub fn fused_output_schema(
    fields: &[String],
    tags: &[String],
    time_index: &str,
    field_kind: FieldKind,
) -> datafusion::common::Result<DFSchemaRef> {
    let field_type = match field_kind {
        FieldKind::Float => ArrowDataType::Float64,
        FieldKind::Histogram => native_histogram_value_type().as_arrow_type(),
    };
    let mut columns = Vec::with_capacity(fields.len() + tags.len() + 1);
    // Marked as the existing planner marks it, for `RANGE` queries and schema conversion.
    columns.push((
        None,
        Arc::new(
            Field::new(
                time_index,
                ArrowDataType::Timestamp(ArrowTimeUnit::Millisecond, None),
                false,
            )
            .with_metadata(std::collections::HashMap::from([(
                datatypes::schema::TIME_INDEX_KEY.to_string(),
                "true".to_string(),
            )])),
        ),
    ));
    for name in fields {
        columns.push((None, Arc::new(Field::new(name, field_type.clone(), true))));
    }
    for name in tags {
        let mut field = Field::new(name, ArrowDataType::Utf8, true);
        // Tells the response layer each row carries its own name.
        if name == METRIC_NAME {
            field = field.with_metadata(datatypes::schema::metric_name_field_metadata());
        }
        columns.push((None, Arc::new(field)));
    }

    let metadata = std::collections::HashMap::from([(
        datatypes::schema::VERSION_KEY.to_string(),
        datatypes::schema::Schema::INITIAL_VERSION.to_string(),
    )]);
    Ok(Arc::new(DFSchema::new_with_metadata(columns, metadata)?))
}

/// The grid a `FusedSeries` publishes on: its root's grid, which inside a subquery is the
/// subquery's grid, or `statement_grid` for a root without one.
fn fused_publish_grid(root: &NativeNode, statement_grid: &Arc<EvalGrid>) -> Arc<EvalGrid> {
    root.output
        .grid()
        .map_or_else(|| Arc::clone(statement_grid), Arc::clone)
}

/// Lowers a tree whose root is a canonical merge into a producer and a canonical router, and
/// returns the plan with the tags its frames carry.
///
/// - The producer runs the merge on every scan partition, so a same-partition collision fails
///   there, and exports one series per label set as a frame.
/// - The router is `SeriesRepartitionExec`'s canonical routing: it publishes a label set once every
///   producer contributed it or ended, and reports a second piece holding a taken position.
///
/// `format` is what the caller reads: rows for a statement root, frames otherwise. `None` when the
/// boundary cannot be built, so the caller keeps its plan.
#[allow(clippy::too_many_arguments)]
pub fn canonical_boundary_stages(
    promql: Arc<str>,
    tree: &NativeTree,
    children: &[LogicalPlan],
    source_tags: &[Vec<String>],
    time_index: &str,
    tags: &[String],
    metric: &Option<Arc<str>>,
    format: FusedOutputFormat,
    root_kind: FieldKind,
    output_tags_of: OutputTags,
    field_names: FieldNames,
) -> Option<(LogicalPlan, Vec<String>)> {
    let NativeExpr::Merge { input } = &tree.root().expr else {
        return None;
    };
    if !canonical_local_prefix(input) {
        return None;
    }
    let NativeType::Samples(schema) = &tree.root().output else {
        return None;
    };
    let grid = schema.eval_grid.as_ref()?;
    let fields = schema
        .fields
        .iter()
        .map(|field| field.name.to_string())
        .collect::<Vec<_>>();
    let output_tags = output_tags_of(tree.root(), source_tags)?;
    let row_tags = with_row_name_column(tree.root(), output_tags.clone());
    // A column-name collision declines, so the caller keeps its plan.
    let value_names = field_names(&promql, &fields);
    let output_schema = fused_output_schema(&value_names, &row_tags, time_index, root_kind).ok()?;

    let producer = FusedSeries::try_new_canonical_producer(
        Arc::clone(&promql),
        tree.clone(),
        FusedSeriesBinding {
            grid: Arc::clone(grid),
            time_index: time_index.to_string(),
            tags: tags.to_vec(),
            metric_name: metric.clone(),
        },
        children.to_vec(),
    )
    .ok()?;
    let producer = LogicalPlan::Extension(Extension {
        node: Arc::new(producer),
    });

    // A consumer above reads the routed frames as an ordinary evaluated input; the statement root
    // converts them to rows.
    if format == FusedOutputFormat::SeriesFrame {
        return Some((producer, output_tags));
    }
    let plan = rows_consumer(
        promql,
        schema,
        Arc::clone(grid),
        time_index,
        &output_tags,
        metric.clone(),
        output_schema,
        producer,
    )
    .ok()?;
    Some((plan, output_tags))
}

/// Builds the rows consumer of an evaluated frame: the producer's frame as its one input.
///
/// `tags` are the labels the frame reports, and `metric_name` names the source metric only when a
/// tag column carries it.
#[allow(clippy::too_many_arguments)]
fn rows_consumer(
    promql: Arc<str>,
    schema: &Arc<datatypes::series::samples::SeriesSchema>,
    grid: Arc<EvalGrid>,
    time_index: &str,
    tags: &[String],
    metric_name: Option<Arc<str>>,
    output_schema: DFSchemaRef,
    producer: LogicalPlan,
) -> datafusion::common::Result<LogicalPlan> {
    let evaluated = NativeType::Samples(Arc::clone(schema));
    let tree = NativeTree::try_new(NativeNode {
        expr: NativeExpr::Input(BoundInput {
            source_index: 0,
            output: evaluated.clone(),
            ordering: NATIVE_ORDERING,
            time_unit: Default::default(),
        }),
        output: evaluated,
    })?;
    // A frame names each series' own metric, so the binding names one only when a tag column does.
    let metric_name = if tags.iter().any(|tag| tag == METRIC_NAME) {
        metric_name
    } else {
        None
    };
    let consumer = FusedSeries::try_new_with_format(
        promql,
        tree,
        FusedSeriesBinding {
            grid,
            time_index: time_index.to_string(),
            tags: tags.to_vec(),
            metric_name,
        },
        vec![producer],
        output_schema,
        FusedOutputFormat::PlainRows,
    )?;
    Ok(LogicalPlan::Extension(Extension {
        node: Arc::new(consumer),
    }))
}

/// Lowers a per-series tree to a producer that runs where its scan is read and, for a rows
/// statement, a consumer that reads the producer's evaluated frames.
///
/// A region plans the producer over a `SeriesScanExec`, whose whole-series contract hands each
/// series to one scan partition; the binding must name the one metric that scan reads.
/// `output_schema` is the rows layout the caller publishes for [`FusedOutputFormat::PlainRows`],
/// and `frame_tags` are the labels the producer's root reports. `Ok(None)` when `tree` has no
/// evaluated samples root; construction failures are errors.
pub fn evaluated_frame_stages(
    promql: Arc<str>,
    tree: NativeTree,
    child: LogicalPlan,
    binding: FusedSeriesBinding,
    format: FusedOutputFormat,
    output_schema: DFSchemaRef,
    frame_tags: &[String],
) -> datafusion::common::Result<Option<LogicalPlan>> {
    let NativeType::Samples(schema) = &tree.root().output else {
        return Ok(None);
    };
    if schema.eval_grid.is_none() {
        return Ok(None);
    }
    let schema = Arc::clone(schema);
    let frame = FusedSeries::series_frame_schema(&tree)?;
    let frame = DFSchema::try_from(frame.as_ref().clone())?;
    let producer = FusedSeries::try_new_with_format(
        Arc::clone(&promql),
        tree,
        binding.clone(),
        vec![child],
        Arc::new(frame),
        FusedOutputFormat::SeriesFrame,
    )?;
    let producer = LogicalPlan::Extension(Extension {
        node: Arc::new(producer),
    });
    if format == FusedOutputFormat::SeriesFrame {
        return Ok(Some(producer));
    }
    rows_consumer(
        promql,
        &schema,
        Arc::clone(&binding.grid),
        &binding.time_index,
        frame_tags,
        binding.metric_name.clone(),
        output_schema,
        producer,
    )
    .map(Some)
}

fn is_raw_series_source(plan: &LogicalPlan) -> bool {
    match plan {
        LogicalPlan::Extension(extension) => extension.node.as_any().is::<RawSeriesSource>(),
        _ => false,
    }
}

/// Whether `plan` is a discovered selector's [`RawSeriesSource`] or [`RowSeriesSource`], or the
/// `Union` of several. It is used as is: wrapping it in another source is refused by the physical
/// planner.
pub fn is_sourced_plan(plan: &LogicalPlan) -> bool {
    matches!(plan, LogicalPlan::Union(_))
        || is_raw_series_source(plan)
        || is_row_series_source(plan)
}

fn is_row_series_source(plan: &LogicalPlan) -> bool {
    match plan {
        LogicalPlan::Extension(extension) => extension.node.as_any().is::<RowSeriesSource>(),
        _ => false,
    }
}

/// One input of a split native aggregate or one metric's raw source behind a discovered selector:
/// the plan it reads and the metric and tag binding it is read under.
pub struct DiscoveredRawSource {
    /// The bare scan, or the plan a split folds when the routes did not prove the series whole.
    pub input: LogicalPlan,
    /// The bound metric; `None` for a split that folds an unnamed discovered union.
    pub metric: Option<Arc<str>>,
    pub tags: Vec<String>,
}

impl From<&RawSeriesSource> for DiscoveredRawSource {
    fn from(source: &RawSeriesSource) -> Self {
        Self {
            input: source.input().clone(),
            metric: Some(Arc::from(source.metric_name())),
            tags: source.tags().to_vec(),
        }
    }
}

/// Borrows the [`RawSeriesSource`] nodes behind `plan` when it is one or the `Union` of them, all
/// reading one physical table without merging label sets or restoring names. A frame
/// redeclaration is not accepted as a raw source. Layouts are not compared here.
pub fn discovered_raw_sources(plan: &LogicalPlan) -> Option<Vec<&RawSeriesSource>> {
    let (sources, single): (&[Arc<LogicalPlan>], Option<&LogicalPlan>) = match plan {
        LogicalPlan::Union(union) => (union.inputs.as_slice(), None),
        single => (&[], Some(single)),
    };
    let mut table: Option<&TableReference> = None;
    let mut scans = Vec::with_capacity(sources.len() + usize::from(single.is_some()));
    for source in sources.iter().map(Arc::as_ref).chain(single) {
        let LogicalPlan::Extension(extension) = source else {
            return None;
        };
        let source = extension.node.as_any().downcast_ref::<RawSeriesSource>()?;
        if source.merges_label_sets() || source.restores_bound_names() {
            return None;
        }
        let LogicalPlan::TableScan(table_scan) = source.input() else {
            return None;
        };
        if *table.get_or_insert(&table_scan.table_name) != &table_scan.table_name {
            return None;
        }
        scans.push(source);
    }
    Some(scans)
}

fn find_input_node(node: &NativeNode, source_index: usize) -> Option<&BoundInput> {
    node.inputs()
        .into_iter()
        .find(|input| input.source_index == source_index)
}

/// Whether `plan` is a typed empty input: an `EmptyRelation` declaring an explicit-label series
/// frame, raw for a discovered selector that matched no table or evaluated for a subquery body
/// whose grid names no point.
pub fn is_typed_empty_input(plan: &LogicalPlan) -> bool {
    let LogicalPlan::EmptyRelation(relation) = plan else {
        return false;
    };
    if relation.produce_one_row {
        return false;
    }
    let Ok(declaration) = SeriesFrameDeclaration::parse(relation.schema.as_arrow()) else {
        return false;
    };
    if declaration.labels() != FrameLabelMode::Explicit {
        return false;
    }
    let Ok(frame) = frame_schema_with(
        declaration.series(),
        FrameLabelMode::Explicit,
        None,
        NATIVE_ORDERING,
    ) else {
        return false;
    };
    relation.schema.as_arrow() == frame.as_ref()
}

#[allow(clippy::too_many_arguments, clippy::type_complexity)]
fn build_evaluated_segment(
    promql: Arc<str>,
    node: &NativeNode,
    children: &[LogicalPlan],
    source_tags: &[Vec<String>],
    source_ids: &[Option<usize>],
    per_source: &[(Option<Arc<str>>, String, Vec<String>)],
    grid: &Arc<EvalGrid>,
    time_index: &str,
    root_kind: FieldKind,
    output_tags_of: OutputTags,
    field_names: FieldNames,
) -> Option<(LogicalPlan, Vec<String>)> {
    let mut sources = Vec::new();
    collect_segment_inputs(node, &mut sources);
    if sources.is_empty() {
        return None;
    }
    let mut inputs = Vec::with_capacity(sources.len());
    let mut local_tags = Vec::with_capacity(sources.len());
    let tree = NativeTree::try_new(rewrite_inner_segment(node, &sources)).ok()?;
    let source_fields = tree_source_fields(&tree).ok()?;
    for (local_index, &index) in sources.iter().enumerate() {
        let child = children.get(index)?.clone();
        let input = find_input_node(node, index)?;
        if input
            .output
            .samples()
            .is_some_and(|schema| schema.eval_grid.is_some())
            || is_sourced_plan(&child)
            || is_typed_empty_input(&child)
        {
            inputs.push(child);
            local_tags.push(source_tags.get(index)?.clone());
        } else {
            let original_index = *source_ids.get(index)?.as_ref()?;
            let (Some((Some(metric), _, tags)), Some(fields)) = (
                per_source.get(original_index),
                source_fields.get(local_index),
            ) else {
                return None;
            };
            inputs.push(LogicalPlan::Extension(Extension {
                node: Arc::new(
                    RawSeriesSource::try_new(
                        Arc::clone(metric),
                        tags.clone(),
                        fields.clone(),
                        child,
                    )
                    .ok()?,
                ),
            }));
            local_tags.push(tags.clone());
        }
    }
    if matches!(tree.root().expr, NativeExpr::Merge { .. }) {
        let (plan, tags) = canonical_boundary_stages(
            Arc::clone(&promql),
            &tree,
            &inputs,
            &local_tags,
            time_index,
            &[],
            &None,
            FusedOutputFormat::SeriesFrame,
            root_kind,
            output_tags_of,
            field_names,
        )?;
        return Some((plan, tags));
    }
    let output_tags = output_tags_of(tree.root(), &local_tags)?;
    let binding = FusedSeriesBinding {
        grid: fused_publish_grid(tree.root(), grid),
        time_index: time_index.to_string(),
        tags: output_tags.clone(),
        metric_name: None,
    };
    let plan = match frame_segment(tree, binding, inputs) {
        Ok(Some(plan)) => plan,
        Ok(None) => return None,
        Err(error) => {
            warn!(
                "cannot build regional segment over sources {:?}: {error}",
                sources
            );
            return None;
        }
    };
    Some((plan, output_tags))
}

/// `Ok(None)` when the native runtime does not support `tree`; construction failures are errors.
fn frame_segment(
    tree: NativeTree,
    binding: FusedSeriesBinding,
    inputs: Vec<LogicalPlan>,
) -> datafusion::common::Result<Option<LogicalPlan>> {
    if !native_tree_supported(&tree) {
        return Ok(None);
    }
    let frame = FusedSeries::series_frame_schema(&tree)?;
    let frame = DFSchema::try_from(frame.as_ref().clone())?;
    let plan = FusedSeries::try_new_with_format(
        Arc::from("segment"),
        tree,
        binding,
        inputs,
        Arc::new(frame),
        FusedOutputFormat::SeriesFrame,
    )?;
    Ok(Some(LogicalPlan::Extension(Extension {
        node: Arc::new(plan),
    })))
}

impl RegionalPlacement {
    /// Whether the complete tree is a single regional producer.
    pub fn at_root(&self) -> bool {
        self.frontend.is_none()
    }

    /// Whether the regional producer is a proven vector match rather than a per-series prefix.
    pub fn is_regional_pair(&self) -> bool {
        self.regional_pair
    }

    /// Whether a regional producer reads this source, so the scans its region runs are the ones
    /// the caller materializes for it.
    pub fn cuts_source(&self, index: usize) -> bool {
        self.frontend.is_some()
            && self
                .cuts
                .iter()
                .map(|cut| cut.source)
                .chain(
                    self.state_cuts
                        .iter()
                        .filter(|cut| cut.region_local)
                        .map(|cut| cut.source),
                )
                .any(|source| source == index)
    }

    /// The aggregate subtrees the frontend folds from the state their producers exported.
    pub fn state_cuts(&self) -> &[RegionalStateCut] {
        &self.state_cuts
    }

    /// Replaces each cut by a frame in its original source slot. Returns `Ok(None)` when a cut
    /// is not a bare-scan source, so the caller keeps the unmodified tree and its unmarked raw
    /// inputs; construction failures are errors.
    #[allow(clippy::type_complexity)]
    pub fn into_frontend(
        self,
        children: &mut [LogicalPlan],
        source_tags: &mut [Vec<String>],
        per_source: &[(Option<Arc<str>>, String, Vec<String>)],
        grid: &Arc<EvalGrid>,
        output_tags_of: OutputTags,
    ) -> datafusion::common::Result<Option<NativeTree>> {
        let Some(frontend) = self.frontend else {
            return Ok(None);
        };
        if children.len() != source_tags.len() {
            return Err(DataFusionError::Internal(format!(
                "regional placement has {} child plans and {} source tag lists",
                children.len(),
                source_tags.len()
            )));
        }
        let cuts = self.cuts;
        let mut producers = Vec::with_capacity(cuts.len());
        for RegionalCut {
            source: index,
            node,
            ranking,
        } in cuts
        {
            let Some(child) = children.get(index) else {
                return Err(DataFusionError::Internal(format!(
                    "regional cut source {index} is out of range for {} child plans",
                    children.len()
                )));
            };
            let Some(sources) = discovered_raw_sources(child) else {
                return Ok(None);
            };
            let Some(tags) = output_tags_of(&node, source_tags) else {
                return Ok(None);
            };
            let local = NativeTree::try_new(if index == 0 {
                node
            } else {
                rewrite_inner_segment(&node, &[index])
            })
            .map_err(|error| {
                DataFusionError::Context(
                    format!("cannot build regional segment over source {index}"),
                    Box::new(error),
                )
            })?;
            let Some((_, time_index, _)) = per_source.get(index) else {
                return Err(DataFusionError::Internal(format!(
                    "regional cut source {index} is out of range for {} prepared sources",
                    per_source.len()
                )));
            };
            let publish_grid = fused_publish_grid(local.root(), grid);
            let mut plans = Vec::with_capacity(sources.len());
            for source in sources {
                let source = DiscoveredRawSource::from(source);
                let binding = FusedSeriesBinding {
                    grid: Arc::clone(&publish_grid),
                    time_index: time_index.clone(),
                    tags: source.tags,
                    metric_name: source.metric,
                };
                let Some(plan) = frame_segment(local.clone(), binding, vec![source.input])
                    .map_err(|error| {
                        DataFusionError::Context(
                            format!("cannot build regional segment over source {index}"),
                            Box::new(error),
                        )
                    })?
                else {
                    return Ok(None);
                };
                plans.push(plan);
            }
            let plan = match plans.len() {
                1 => plans.pop().expect("one regional producer"),
                _ => LogicalPlan::Union(
                    Union::try_new_with_loose_types(plans.into_iter().map(Arc::new).collect())
                        .map_err(|error| {
                            DataFusionError::Context(
                                format!("cannot union regional segments over source {index}"),
                                Box::new(error),
                            )
                        })?,
                ),
            };
            // The ranking a composed candidate is proved by reads the frame this producer
            // publishes, so it is built here as that frame's one consumer.
            let plan = match ranking {
                Some(ranking) => {
                    let local = NativeTree::try_new(ranking).map_err(|error| {
                        DataFusionError::Context(
                            format!("cannot build the regional ranking over source {index}"),
                            Box::new(error),
                        )
                    })?;
                    // The stage publishes the frame the candidate published, so it declares that
                    // frame's metric: the producer's name binding is the one its frames were built
                    // with.
                    let metric_name = match &plan {
                        LogicalPlan::Extension(extension) => extension
                            .node
                            .as_any()
                            .downcast_ref::<FusedSeries>()
                            .and_then(|fused| fused.binding().metric_name.clone()),
                        _ => None,
                    };
                    let binding = FusedSeriesBinding {
                        grid: fused_publish_grid(local.root(), grid),
                        time_index: time_index.clone(),
                        tags: tags.clone(),
                        metric_name,
                    };
                    let Some(ranked) =
                        frame_segment(local, binding, vec![plan]).map_err(|error| {
                            DataFusionError::Context(
                                format!("cannot build the regional ranking over source {index}"),
                                Box::new(error),
                            )
                        })?
                    else {
                        return Ok(None);
                    };
                    ranked
                }
                None => plan,
            };
            producers.push((index, plan, tags));
        }
        for (index, plan, tags) in producers {
            children[index] = plan;
            source_tags[index] = tags;
        }
        Ok(Some(frontend))
    }
}

/// Builds one segment's plan from a subtree without cutting again, and returns it with its output
/// tags. `None` when any part cannot be built.
#[allow(clippy::type_complexity)]
fn build_inner_segment(
    node: &NativeNode,
    bare_scans: &[LogicalPlan],
    per_source: &[(Option<Arc<str>>, String, Vec<String>)],
    grid: &Arc<EvalGrid>,
    output_tags_of: OutputTags,
) -> Option<(LogicalPlan, Vec<String>)> {
    let mut sources = Vec::new();
    collect_segment_inputs(node, &mut sources);
    if sources.is_empty() {
        return None;
    }
    let scans = sources
        .iter()
        .map(|&index| bare_scans.get(index).cloned())
        .collect::<Option<Vec<_>>>()?;
    let source_tags = sources
        .iter()
        .map(|&index| per_source.get(index).map(|(_, _, tags)| tags.clone()))
        .collect::<Option<Vec<_>>>()?;
    let tree = NativeTree::try_new(rewrite_inner_segment(node, &sources)).ok()?;
    let output_tags = output_tags_of(tree.root(), &source_tags)?;
    let segment_grid = fused_publish_grid(tree.root(), grid);
    let (inputs, metric, time_index, tags) = if let [index] = sources.as_slice() {
        let (metric, time_index, tags) = per_source.get(*index)?;
        (scans, metric.clone(), time_index.clone(), tags.clone())
    } else {
        // One binding cannot describe several sources, so each child that does not already answer
        // the frame gets its own explicit-label source.
        let source_fields = tree_source_fields(&tree).ok()?;
        let mut children = Vec::with_capacity(sources.len());
        for (local_index, &source_index) in sources.iter().enumerate() {
            let scan = scans.get(local_index)?;
            if is_sourced_plan(scan) || is_typed_empty_input(scan) {
                children.push(scan.clone());
                continue;
            }
            let (Some((Some(metric), _, source_tags)), Some(fields)) =
                (per_source.get(source_index), source_fields.get(local_index))
            else {
                return None;
            };
            children.push(LogicalPlan::Extension(Extension {
                node: Arc::new(
                    RawSeriesSource::try_new(
                        Arc::clone(metric),
                        source_tags.clone(),
                        fields.clone(),
                        scan.clone(),
                    )
                    .ok()?,
                ),
            }));
        }
        let time_index = per_source.get(*sources.first()?)?.1.clone();
        (children, None, time_index, output_tags.clone())
    };
    let binding = FusedSeriesBinding {
        grid: segment_grid,
        time_index,
        tags,
        metric_name: metric,
    };
    let plan = match frame_segment(tree, binding, inputs) {
        Ok(Some(plan)) => plan,
        Ok(None) => return None,
        Err(error) => {
            warn!(
                "cannot build regional segment over sources {:?}: {error}",
                sources
            );
            return None;
        }
    };
    Some((plan, output_tags))
}

/// Plans `tree` as several segments, or `None` when there is nothing to cut or a segment cannot be
/// built; the caller then keeps the unsegmented plan.
///
/// Nested segments publish frames for their parents; only the statement root publishes rows, named
/// through [`FieldNames`] and [`RootSchema`]. `bare_scans` names the scans an operator-local cut
/// may read directly; `None` makes every cut read the inputs the caller already built.
#[allow(clippy::too_many_arguments, clippy::type_complexity)]
pub fn segment_tree(
    promql: Arc<str>,
    tree: &NativeTree,
    children: &[LogicalPlan],
    source_tags: &[Vec<String>],
    bare_scans: Option<&[LogicalPlan]>,
    per_source: &[(Option<Arc<str>>, String, Vec<String>)],
    grid: &Arc<EvalGrid>,
    time_index: &str,
    tags: &[String],
    metric: &Option<Arc<str>>,
    format: FusedOutputFormat,
    canonical_segmentation: bool,
    root_kind: FieldKind,
    output_tags_of: OutputTags,
    field_names: FieldNames,
    root_schema: RootSchema,
) -> Option<LogicalPlan> {
    if !segmentable(tree.root()) {
        return None;
    }
    let mut current_tree = tree.clone();
    let mut current_children = children.to_vec();
    let mut current_tags = source_tags.to_vec();
    // An evaluated input already names a producer, not its underlying scan. Only raw
    // inputs may contribute their metric and time column to a subsequent binding.
    let mut current_source_ids = vec![None; children.len()];
    for input in tree.root().inputs() {
        if input
            .output
            .samples()
            .is_some_and(|schema| schema.eval_grid.is_none())
        {
            *current_source_ids.get_mut(input.source_index)? = Some(input.source_index);
        }
    }
    let mut first_iteration = true;
    let mut changed = false;
    loop {
        if !segmentable(current_tree.root()) {
            break;
        }
        let segment = cut_segments(current_tree.root(), canonical_segmentation);
        if segment.cut.is_empty() {
            break;
        }
        let mut inputs = Vec::with_capacity(segment.sources.len() + segment.cut.len());
        let mut child_tags = Vec::with_capacity(inputs.capacity());
        for &index in &segment.sources {
            let child = current_children.get(index)?;
            inputs.push(child.clone());
            child_tags.push(current_tags.get(index).cloned().unwrap_or_default());
        }
        let mut child_source_ids = segment
            .sources
            .iter()
            .map(|&index| current_source_ids.get(index).copied().flatten())
            .collect::<Vec<_>>();
        let segmented_cut = |cut: &NativeNode| -> Option<(LogicalPlan, Vec<String>)> {
            let cut_tree = NativeTree::try_new(cut.clone()).ok()?;
            let plan = segment_tree(
                Arc::clone(&promql),
                &cut_tree,
                &current_children,
                &current_tags,
                bare_scans,
                per_source,
                grid,
                time_index,
                tags,
                metric,
                FusedOutputFormat::SeriesFrame,
                canonical_segmentation,
                root_kind,
                output_tags_of,
                field_names,
                root_schema,
            )?;
            Some((plan, output_tags_of(cut, &current_tags)?))
        };
        for cut in &segment.cut {
            // A cut wrapping a global consumer is segmented recursively, so its inner canonical
            // boundary stays below the consumer.
            let canonical = matches!(cut.expr, NativeExpr::Merge { .. });
            let built = if first_iteration && contains_global_consumer(cut) {
                segmented_cut(cut)
            } else if first_iteration
                && !canonical
                && region_local_segment(cut)
                && let Some(bare_scans) = bare_scans
            {
                build_inner_segment(cut, bare_scans, per_source, grid, output_tags_of)
            } else {
                None
            };
            if built.is_none() && contains_global_consumer(cut) {
                return None;
            }
            // Otherwise the cut is built over the frames this loop has already published.
            let built = built.or_else(|| {
                build_evaluated_segment(
                    Arc::clone(&promql),
                    cut,
                    &current_children,
                    &current_tags,
                    &current_source_ids,
                    per_source,
                    grid,
                    time_index,
                    root_kind,
                    output_tags_of,
                    field_names,
                )
            });
            // `canonical_boundary_stages` refuses a prefix that is itself a boundary, so a
            // canonical cut whose prefix is one becomes a segment of its own first.
            let built = built.or_else(|| {
                (first_iteration && canonical)
                    .then(|| segmented_cut(cut))
                    .flatten()
            });
            let (plan, cut_tags) = built?;
            inputs.push(plan);
            child_tags.push(cut_tags);
            child_source_ids.push(None);
        }
        let parent = NativeTree::try_new(segment.node).ok()?;
        first_iteration = false;
        current_tree = parent;
        current_children = inputs;
        current_tags = child_tags;
        current_source_ids = child_source_ids;
        changed = true;
    }
    if !changed {
        return None;
    }
    let parent = current_tree;
    let mut inputs = current_children;
    let mut child_tags = current_tags;
    // A merge at this segment's root still needs its own boundary.
    if let NativeExpr::Merge { input } = &parent.root().expr {
        let source_fields = tree_source_fields(&parent).ok();
        for index in 0..inputs.len() {
            let bound = find_input_node(input, index)?;
            if bound
                .output
                .samples()
                .is_some_and(|schema| schema.eval_grid.is_none())
                && !is_raw_series_source(&inputs[index])
            {
                let source_index = current_source_ids.get(index).copied().flatten()?;
                let (Some((Some(source_metric), _, source_tags)), Some(fields)) = (
                    per_source.get(source_index),
                    source_fields.as_ref().and_then(|fields| fields.get(index)),
                ) else {
                    return None;
                };
                let Ok(source) = RawSeriesSource::try_new(
                    Arc::clone(source_metric),
                    source_tags.clone(),
                    fields.clone(),
                    inputs[index].clone(),
                ) else {
                    return None;
                };
                inputs[index] = LogicalPlan::Extension(Extension {
                    node: Arc::new(source),
                });
                child_tags[index] = source_tags.clone();
            }
        }
        return canonical_boundary_stages(
            Arc::clone(&promql),
            &parent,
            &inputs,
            &child_tags,
            time_index,
            tags,
            metric,
            format,
            root_kind,
            output_tags_of,
            field_names,
        )
        .map(|(plan, _)| plan);
    }
    // Physical planning cannot fall back, so refuse here what the runtime would refuse.
    if !native_tree_supported(&parent) {
        return None;
    }
    let output_schema = match format {
        FusedOutputFormat::PlainRows => {
            root_schema(&promql, &parent, &child_tags, time_index, root_kind)?
        }
        FusedOutputFormat::SeriesFrame => {
            let Ok(frame) = FusedSeries::series_frame_schema(&parent) else {
                return None;
            };
            let Ok(schema) = DFSchema::try_from(frame.as_ref().clone()) else {
                return None;
            };
            Arc::new(schema)
        }
    };
    // A recursive segment keeps its own source's metric; its parent's would relabel both inputs.
    let segment_binding = |source_ids: &[Option<usize>]| -> (Option<Arc<str>>, String) {
        let mut sources = source_ids.iter().flatten().copied();
        let Some(source) = sources.next() else {
            return (metric.clone(), time_index.to_string());
        };
        if sources.next().is_some() {
            return (None, time_index.to_string());
        }
        per_source.get(source).map_or_else(
            || (metric.clone(), time_index.to_string()),
            |(metric, time, _)| {
                let time = if format == FusedOutputFormat::PlainRows {
                    time_index.to_string()
                } else {
                    time.clone()
                };
                (metric.clone(), time)
            },
        )
    };
    let (segment_metric, segment_time_index) = segment_binding(&current_source_ids);
    // Recursion reaches a cut inside a subquery window with the statement's grid, not the
    // subquery's, so the root's own grid is bound.
    let publish_grid = fused_publish_grid(parent.root(), grid);
    let Ok(plan) = FusedSeries::try_new_with_format(
        Arc::clone(&promql),
        parent,
        FusedSeriesBinding {
            grid: publish_grid,
            time_index: segment_time_index,
            tags: tags.to_vec(),
            metric_name: segment_metric,
        },
        inputs,
        output_schema,
        format,
    ) else {
        return None;
    };
    Some(LogicalPlan::Extension(Extension {
        node: Arc::new(plan),
    }))
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use datafusion::arrow::datatypes::{DataType, Schema, SchemaRef};
    use datafusion::logical_expr::{EmptyRelation, TableScanBuilder, TableSource, Union};
    use datatypes::series::SeriesOrdering;
    use datatypes::series::samples::{FieldSpec, SeriesSchema};
    use datatypes::series::time::{EvalGrid, GridSpec};

    use super::*;
    use crate::histogram_eval::{HistogramFunction, NativeHistogramFunction};
    use crate::map::MathOp;
    use crate::native::plan::{
        AggregateKind, AggregateStage, BoundAggregate, BoundInput, BoundInstant, BoundMap,
        BoundScalar, BoundVectorOp, BoundWindow, Grouping, InstantValue, MapOp,
    };
    use crate::range_eval::{RangeFunction, RangeWindow};
    use crate::vector_match::{BinaryMatching, BinaryOp, Cardinality, FillValues, MatchingLabels};

    fn grid() -> Arc<EvalGrid> {
        Arc::new(EvalGrid::try_new(GridSpec::try_new(0, 1, 4).unwrap()).unwrap())
    }

    fn evaluated(grid: &Arc<EvalGrid>) -> NativeType {
        NativeType::Samples(Arc::new(SeriesSchema {
            fields: vec![FieldSpec {
                name: Arc::from("value"),
            }]
            .into(),
            eval_grid: Some(Arc::clone(grid)),
        }))
    }

    fn map_over(inner: NativeNode) -> NativeNode {
        let output = inner
            .output
            .grid()
            .expect("a map reads an evaluated vector")
            .clone();
        NativeNode {
            expr: NativeExpr::Map {
                input: Box::new(inner),
                op: BoundMap {
                    ops: vec![MapOp::Math(MathOp::Abs)].into(),
                },
            },
            output: evaluated(&output),
        }
    }

    fn selection(inner: NativeNode, output: NativeType) -> NativeNode {
        let grid = output
            .grid()
            .expect("a selection answers on a grid")
            .clone();
        NativeNode {
            expr: NativeExpr::Instant {
                input: Box::new(inner),
                op: BoundInstant {
                    lookback_ms: 300_000,
                    offset_ms: 0,
                    at_ms: None,
                    value: InstantValue::Sample,
                    output_grid: grid,
                },
            },
            output,
        }
    }

    fn point_count_grid(step_ms: i64, len: u64) -> Arc<EvalGrid> {
        Arc::new(EvalGrid::try_new(GridSpec::try_new(0, step_ms, len).unwrap()).unwrap())
    }

    /// A subquery window over `inner`, which is evaluated on `input_grid`, answering on
    /// `output_grid`.
    fn subquery_window(
        inner: NativeNode,
        input_grid: &Arc<EvalGrid>,
        output_grid: &Arc<EvalGrid>,
        function: RangeFunction,
    ) -> NativeNode {
        NativeNode {
            expr: NativeExpr::Window {
                input: Box::new(inner),
                op: BoundWindow {
                    function,
                    window: RangeWindow {
                        range_ms: 60_000,
                        offset_ms: 0,
                        anchor_ms: None,
                        modifier: None,
                    },
                    input_grid: Some(Arc::clone(input_grid)),
                    output_grid: Arc::clone(output_grid),
                },
            },
            output: evaluated(output_grid),
        }
    }

    fn proven_route() -> SelectorRoute {
        SelectorRoute {
            whole_series: true,
            keys_survive_metadata_drop: true,
            colocation: None,
            typed_empty: false,
            named_bare_scan: true,
        }
    }

    /// The cuts a placement decided, as `(source, prefix)` pairs.
    fn cuts(placement: &RegionalPlacement) -> Vec<(usize, &NativeNode)> {
        placement
            .cuts
            .iter()
            .map(|cut| (cut.source, &cut.node))
            .collect()
    }

    fn instant_on(input_grid: &Arc<EvalGrid>) -> NativeNode {
        selection(raw_input_node(0), evaluated(input_grid))
    }

    #[derive(Debug)]
    struct TestTableSource(SchemaRef);

    impl TableSource for TestTableSource {
        fn schema(&self) -> SchemaRef {
            Arc::clone(&self.0)
        }
    }

    fn table_scan(name: &str) -> LogicalPlan {
        let schema = Arc::new(Schema::new(vec![Field::new("ts", DataType::Int64, false)]));
        LogicalPlan::TableScan(
            TableScanBuilder::new(name, Arc::new(TestTableSource(schema)))
                .build()
                .unwrap(),
        )
    }

    fn raw_source_over(child: LogicalPlan) -> LogicalPlan {
        LogicalPlan::Extension(Extension {
            node: Arc::new(
                RawSeriesSource::try_new(
                    Arc::from("cpu"),
                    vec!["host".to_string()],
                    vec!["value".to_string()],
                    child,
                )
                .unwrap(),
            ),
        })
    }

    fn table_raw_source(name: &str) -> LogicalPlan {
        raw_source_over(table_scan(name))
    }

    fn empty_input() -> LogicalPlan {
        LogicalPlan::EmptyRelation(EmptyRelation {
            produce_one_row: false,
            schema: Arc::new(DFSchema::empty()),
        })
    }

    fn scalar_node(grid: &Arc<EvalGrid>) -> NativeNode {
        NativeNode {
            expr: NativeExpr::EvalTime { date: None },
            output: NativeType::Scalar(Arc::clone(grid)),
        }
    }

    fn row_source() -> LogicalPlan {
        LogicalPlan::Extension(Extension {
            node: Arc::new(
                RowSeriesSource::try_new(
                    Arc::from("cpu"),
                    vec!["host".to_string()],
                    "ts".to_string(),
                    vec!["value".to_string()],
                    empty_input(),
                )
                .unwrap(),
            ),
        })
    }

    fn raw_source() -> LogicalPlan {
        raw_source_over(empty_input())
    }

    fn segment_child_of(child: LogicalPlan, grid: &Arc<EvalGrid>) -> LogicalPlan {
        let node = selection(raw_input_node(0), evaluated(grid));
        let (plan, _) = build_evaluated_segment(
            Arc::from("value"),
            &node,
            std::slice::from_ref(&child),
            &[vec!["host".to_string()]],
            &[Some(0)],
            &[(
                Some(Arc::from("cpu")),
                "ts".to_string(),
                vec!["host".to_string()],
            )],
            grid,
            "ts",
            FieldKind::Float,
            |_, tags| Some(tags.first()?.clone()),
            |_, fields| fields.to_vec(),
        )
        .expect("the segment builds");
        let LogicalPlan::Extension(extension) = plan else {
            panic!("the segment is a FusedSeries extension");
        };
        let fused = extension
            .node
            .as_any()
            .downcast_ref::<FusedSeries>()
            .expect("the segment is a FusedSeries");
        let [child] = fused.children() else {
            panic!("the segment has one source");
        };
        child.clone()
    }

    #[test]
    fn frame_segment_returns_construction_errors_as_errors() {
        let grid = grid();
        let binding = FusedSeriesBinding {
            grid: Arc::clone(&grid),
            time_index: "ts".to_string(),
            tags: vec!["host".to_string()],
            metric_name: Some(Arc::from("cpu")),
        };
        let scalar = NativeTree::try_new(scalar_node(&grid)).unwrap();
        let error = frame_segment(scalar, binding.clone(), vec![raw_source()])
            .expect_err("a scalar segment cannot declare a frame schema");
        assert!(error.to_string().contains("scalar root"), "{error}");

        let raw_tree = NativeTree::try_new(raw_input_node(0)).unwrap();
        assert!(
            frame_segment(raw_tree, binding, vec![raw_source()])
                .expect("an unsupported tree is not an error")
                .is_none()
        );
    }

    #[test]
    fn into_frontend_rejects_a_length_mismatch_and_an_out_of_range_cut() {
        let grid = grid();
        let mut children = vec![raw_source()];
        let mut source_tags = vec![vec!["host".to_string()], vec!["host".to_string()]];
        let mismatch = RegionalPlacement {
            frontend: Some(NativeTree::try_new(scalar_node(&grid)).unwrap()),
            cuts: Vec::new(),
            state_cuts: Vec::new(),
            regional_pair: false,
        };
        let error = mismatch
            .into_frontend(&mut children, &mut source_tags, &[], &grid, |_, tags| {
                Some(tags.first()?.clone())
            })
            .expect_err("a child/tag length mismatch is a planner bug");
        assert!(error.to_string().contains("source tag lists"), "{error}");

        let mut source_tags = vec![vec!["host".to_string()]];
        let out_of_range = RegionalPlacement {
            frontend: Some(NativeTree::try_new(scalar_node(&grid)).unwrap()),
            cuts: vec![RegionalCut {
                source: 1,
                node: selection(raw_input_node(1), evaluated(&grid)),
                ranking: None,
            }],
            state_cuts: Vec::new(),
            regional_pair: false,
        };
        let error = out_of_range
            .into_frontend(
                &mut children,
                &mut source_tags,
                &[(
                    Some(Arc::from("cpu")),
                    "ts".to_string(),
                    vec!["host".to_string()],
                )],
                &grid,
                |_, tags| Some(tags.first()?.clone()),
            )
            .expect_err("a cut naming a missing child is a planner bug");
        assert!(
            error.to_string().contains("source 1 is out of range"),
            "{error}"
        );
    }

    #[test]
    fn into_frontend_propagates_a_failed_producer() {
        let grid = grid();
        let mut children = vec![table_raw_source("a"), table_raw_source("b")];
        let mut source_tags = vec![vec!["host".to_string()], vec!["host".to_string()]];
        let original_children = children.clone();
        let original_tags = source_tags.clone();
        let per_source = vec![
            (
                Some(Arc::from("cpu")),
                "ts".to_string(),
                vec!["host".to_string()],
            );
            2
        ];
        let placement = RegionalPlacement {
            frontend: Some(NativeTree::try_new(scalar_node(&grid)).unwrap()),
            cuts: vec![
                RegionalCut {
                    source: 0,
                    node: selection(raw_input_node(0), evaluated(&grid)),
                    ranking: None,
                },
                RegionalCut {
                    source: 1,
                    node: scalar_node(&grid),
                    ranking: None,
                },
            ],
            state_cuts: Vec::new(),
            regional_pair: false,
        };
        let error = placement
            .into_frontend(
                &mut children,
                &mut source_tags,
                &per_source,
                &grid,
                |_, _| Some(vec!["renamed_host".to_string()]),
            )
            .expect_err("a failed second producer must not be discarded");
        let message = error.to_string();
        assert!(message.contains("source 1"), "{message}");
        assert!(message.contains("scalar root"), "{message}");
        assert_eq!(children, original_children);
        assert_eq!(source_tags, original_tags);
    }

    #[test]
    fn a_sourced_plan_is_not_wrapped_in_another_source() {
        let grid = grid();
        let row = row_source();
        let raw = raw_source();
        let union = LogicalPlan::Union(
            Union::try_new(vec![Arc::new(row.clone()), Arc::new(row.clone())]).unwrap(),
        );
        let table = LogicalPlan::EmptyRelation(EmptyRelation {
            produce_one_row: true,
            schema: Arc::new(DFSchema::empty()),
        });
        assert!(!is_sourced_plan(&table));

        assert_eq!(segment_child_of(row.clone(), &grid), row);
        assert_eq!(segment_child_of(raw.clone(), &grid), raw);
        assert_eq!(segment_child_of(union.clone(), &grid), union);
    }

    #[test]
    fn discovered_raw_sources_rejects_a_union_over_two_tables() {
        let same_table = LogicalPlan::Union(
            Union::try_new(vec![
                Arc::new(table_raw_source("a")),
                Arc::new(table_raw_source("a")),
            ])
            .unwrap(),
        );
        assert_eq!(
            2,
            discovered_raw_sources(&same_table)
                .expect("a union over one physical table yields one input per source")
                .len()
        );
        let two_tables = LogicalPlan::Union(
            Union::try_new(vec![
                Arc::new(table_raw_source("a")),
                Arc::new(table_raw_source("b")),
            ])
            .unwrap(),
        );
        assert!(
            discovered_raw_sources(&two_tables).is_none(),
            "a union over two physical tables is not one discovered selector's source"
        );
    }

    fn raw_input_node(source_index: usize) -> NativeNode {
        let raw = NativeType::Samples(Arc::new(SeriesSchema {
            fields: vec![FieldSpec {
                name: Arc::from("value"),
            }]
            .into(),
            eval_grid: None,
        }));
        NativeNode {
            expr: NativeExpr::Input(BoundInput {
                source_index,
                output: raw.clone(),
                ordering: SeriesOrdering::Contiguous,
                time_unit: Default::default(),
            }),
            output: raw,
        }
    }

    fn window_over_raw(grid: &Arc<EvalGrid>, function: RangeFunction) -> NativeNode {
        NativeNode {
            expr: NativeExpr::Window {
                input: Box::new(raw_input_node(0)),
                op: BoundWindow {
                    function,
                    window: RangeWindow {
                        range_ms: 60_000,
                        offset_ms: 0,
                        anchor_ms: None,
                        modifier: None,
                    },
                    input_grid: None,
                    output_grid: Arc::clone(grid),
                },
            },
            output: evaluated(grid),
        }
    }

    fn proven(keys_survive_metadata_drop: bool) -> SelectorRoute {
        SelectorRoute {
            keys_survive_metadata_drop,
            ..proven_route()
        }
    }

    #[test]
    fn regional_placement_cuts_both_operands_when_the_match_key_is_computed() {
        let grid = grid();
        let binary = |left, op, labels, right| NativeNode {
            expr: NativeExpr::Binary {
                left: Box::new(left),
                right: Box::new(right),
                matching: BinaryMatching {
                    op,
                    return_bool: false,
                    labels,
                    cardinality: Cardinality::OneToOne,
                    fill: FillValues::default(),
                },
            },
            output: evaluated(&grid),
        };
        let product = |source| {
            binary(
                selection(raw_input_node(source), evaluated(&grid)),
                BinaryOp::Mul,
                MatchingLabels::Ignoring(vec![]),
                NativeNode {
                    expr: NativeExpr::Scalar(BoundScalar { value: 2.0 }),
                    output: NativeType::Scalar(Arc::clone(&grid)),
                },
            )
        };
        let route = SelectorRoute {
            colocation: Some(ColocationRoute {
                table_id: 1,
                partition_keys: vec!["host".to_string()].into(),
            }),
            ..proven_route()
        };
        let routes = [route.clone(), route];
        let tags = vec![vec![METRIC_NAME.to_string(), "host".to_string()]; 2];
        let place = |labels, kind| {
            let root = binary(
                product(0),
                BinaryOp::Add,
                MatchingLabels::On(labels),
                product(1),
            );
            regional_placement(
                &NativeTree::try_new(root).unwrap(),
                &routes,
                kind,
                &tags,
                false,
            )
            .unwrap()
            .unwrap()
        };
        let cut = place(
            vec![Arc::from(METRIC_NAME), Arc::from("host")],
            FieldKind::Float,
        );
        assert!(!cut.is_regional_pair());
        assert!(
            matches!(cuts(&cut).as_slice(), [(0, left), (1, right)] if exportable(left) && exportable(right))
        );
        assert!(place(vec![Arc::from("host")], FieldKind::Float).is_regional_pair());
        let histogram_pair = place(vec![Arc::from("host")], FieldKind::Histogram);
        assert!(!histogram_pair.is_regional_pair());
        assert_eq!(2, histogram_pair.cuts.len());
    }

    /// A composed statement ranks the candidate's frame in a stage of its own, whichever operand
    /// the ranking is written on, so the candidate's one consumer is that ranking. A statement over
    /// one source reads the one frame a cut replaces, so it ranks that frame in place.
    #[test]
    fn regional_placement_ranks_a_candidate_frame_in_a_stage_of_its_own() {
        let grid = grid();
        let routes = [proven_route(), proven_route()];
        let tags = vec![vec![METRIC_NAME.to_string(), "host".to_string()]; 2];
        let ranking = |source: usize| NativeNode {
            expr: NativeExpr::Vector {
                input: Box::new(selection(raw_input_node(source), evaluated(&grid))),
                op: BoundVectorOp::TopK {
                    k: 5.0,
                    top: true,
                    group: Grouping::By(Arc::new([])),
                },
            },
            output: evaluated(&grid),
        };
        let selected = |source: usize| selection(raw_input_node(source), evaluated(&grid));
        let product = |left: NativeNode, right: NativeNode| NativeNode {
            expr: NativeExpr::Binary {
                left: Box::new(left),
                right: Box::new(right),
                matching: BinaryMatching {
                    op: BinaryOp::Mul,
                    return_bool: false,
                    labels: MatchingLabels::Ignoring(vec![]),
                    cardinality: Cardinality::OneToOne,
                    fill: FillValues::default(),
                },
            },
            output: evaluated(&grid),
        };
        /// Whether `side` reads the frame source `source` publishes.
        fn reads_frame(side: &NativeNode, source: usize) -> bool {
            matches!(&side.expr, NativeExpr::Input(bound) if bound.source_index == source)
        }
        for (message, source) in [
            ("the ranking is the left operand", 0),
            ("the ranking is the right operand", 1),
        ] {
            let (left, right) = if source == 0 {
                (ranking(0), selected(1))
            } else {
                (selected(0), ranking(1))
            };
            let tree = NativeTree::try_new(product(left, right)).unwrap();
            let placement = regional_placement(&tree, &routes, FieldKind::Float, &tags, true)
                .unwrap()
                .expect("a composed ranking places its prefix");
            // Both operands place, so the cut list holds one entry per source in either order:
            // the ranked source's prefix and the other operand's plain per-series prefix.
            assert_eq!(2, placement.cuts.len(), "{message}");
            let mut rankings = placement.cuts.iter().filter(|cut| cut.ranking.is_some());
            let Some(ranked) = rankings.next() else {
                panic!(
                    "{message}: the composed statement keeps a ranking over the candidate frame"
                );
            };
            assert!(
                rankings.next().is_none(),
                "{message}: exactly one cut carries a ranking"
            );
            assert_eq!(source, ranked.source, "{message}");
            assert!(
                matches!(ranked.node.expr, NativeExpr::Vector { .. }),
                "{message}: the region ranks the prefix"
            );
            let Some(stage) = &ranked.ranking else {
                unreachable!("a filtered cut carries its ranking");
            };
            assert!(
                matches!(&stage.expr, NativeExpr::Vector { input, .. }
                    if matches!(&input.expr, NativeExpr::Input(bound) if bound.source_index == 0)),
                "{message}: the stage ranks the frame it reads"
            );
            let other = placement
                .cuts
                .iter()
                .find(|cut| cut.source != source)
                .unwrap_or_else(|| panic!("{message}: the other operand keeps its own prefix"));
            assert!(
                other.ranking.is_none() && !matches!(other.node.expr, NativeExpr::Vector { .. }),
                "{message}: the other operand is cut without a ranking"
            );
            let frontend = placement
                .frontend
                .as_ref()
                .expect("the composition stays above");
            assert!(
                matches!(&frontend.root().expr, NativeExpr::Binary { left, right, .. }
                    if reads_frame(left, source) || reads_frame(right, source)),
                "{message}: the composition reads the ranked frame instead of ranking it again"
            );
        }
        // A statement over one source reads the one frame its cut replaces, so the ranking it
        // composes with a data-free operand stays the candidate's consumer rather than a stage.
        let composed = NativeNode {
            expr: NativeExpr::Binary {
                left: Box::new(ranking(0)),
                right: Box::new(scalar_node(&grid)),
                matching: BinaryMatching {
                    op: BinaryOp::Mul,
                    return_bool: false,
                    labels: MatchingLabels::Ignoring(vec![]),
                    cardinality: Cardinality::OneToOne,
                    fill: FillValues::default(),
                },
            },
            output: evaluated(&grid),
        };
        let placement = regional_placement(
            &NativeTree::try_new(composed).unwrap(),
            &routes[..1],
            FieldKind::Float,
            &tags[..1],
            true,
        )
        .unwrap()
        .expect("a proven ranking places its prefix");
        let [RegionalCut { ranking, .. }] = placement.cuts.as_slice() else {
            panic!("the region ranks one prefix");
        };
        assert!(
            ranking.is_none(),
            "the statement's own ranking consumes the candidate frame"
        );
        assert!(
            matches!(&placement.frontend.as_ref().expect("the ranking stays above").root().expr,
                NativeExpr::Binary { left, .. }
                    if matches!(&left.expr, NativeExpr::Vector { input, .. }
                        if matches!(&input.expr, NativeExpr::Input(bound) if bound.source_index == 0))),
            "the frontend ranks the regional frame in place"
        );
    }

    #[test]
    fn regional_placement_evaluates_an_instant_prefix_over_proven_raw_input() {
        let grid = grid();
        let instant = selection(raw_input_node(0), evaluated(&grid));
        let tree = NativeTree::try_new(instant).unwrap();
        let placement = regional_placement(&tree, &[proven(true)], FieldKind::Float, &[], true)
            .unwrap()
            .expect("an instant selection over a proven raw input places in the region");
        assert!(
            placement.at_root(),
            "the whole per-series instant prefix is one regional producer"
        );
    }

    fn scalar_on(grid: &Arc<EvalGrid>, value: f64) -> NativeNode {
        NativeNode {
            expr: NativeExpr::Scalar(BoundScalar { value }),
            output: NativeType::Scalar(Arc::clone(grid)),
        }
    }

    fn multiplied_by_scalar(left: NativeNode, grid: &Arc<EvalGrid>) -> NativeNode {
        NativeNode {
            expr: NativeExpr::Binary {
                left: Box::new(left),
                right: Box::new(scalar_on(grid, 2.0)),
                matching: BinaryMatching {
                    op: BinaryOp::Mul,
                    return_bool: false,
                    labels: MatchingLabels::Ignoring(Vec::new()),
                    cardinality: Cardinality::OneToOne,
                    fill: FillValues::default(),
                },
            },
            output: evaluated(grid),
        }
    }

    fn histogram_count_of(input: NativeNode, grid: &Arc<EvalGrid>) -> NativeNode {
        NativeNode {
            expr: NativeExpr::Map {
                input: Box::new(input),
                op: BoundMap {
                    ops: vec![MapOp::Histogram(NativeHistogramFunction::Count)].into(),
                },
            },
            output: evaluated(grid),
        }
    }

    fn topk_over(input: NativeNode, grid: &Arc<EvalGrid>) -> NativeNode {
        NativeNode {
            expr: NativeExpr::Vector {
                input: Box::new(input),
                op: BoundVectorOp::TopK {
                    k: 1.0,
                    top: true,
                    group: Grouping::By(Arc::from([])),
                },
            },
            output: evaluated(grid),
        }
    }

    /// A histogram-valued per-series prefix is a safe evaluated frame: frames carry histogram
    /// fields. A route that may split a series across regions keeps the raw source.
    #[test]
    fn regional_placement_publishes_histogram_valued_prefixes() {
        let grid = grid();
        for (what, node) in [
            (
                "an instant selection",
                selection(raw_input_node(0), evaluated(&grid)),
            ),
            (
                "last_over_time",
                window_over_raw(&grid, RangeFunction::LastOverTime),
            ),
            (
                "first_over_time",
                window_over_raw(&grid, RangeFunction::FirstOverTime),
            ),
        ] {
            let tree = NativeTree::try_new(node).unwrap();
            let placement =
                regional_placement(&tree, &[proven(true)], FieldKind::Histogram, &[], false)
                    .unwrap()
                    .unwrap_or_else(|| panic!("{what} is a safe evaluated frame: {tree}"));
            assert!(placement.at_root(), "{what} runs as the regional producer");
            assert!(placement.cuts.is_empty(), "{what} needs no cut");
        }

        let split_route = [SelectorRoute {
            whole_series: false,
            ..proven_route()
        }];
        for (what, node) in [
            (
                "an instant selection",
                selection(raw_input_node(0), evaluated(&grid)),
            ),
            (
                "last_over_time",
                window_over_raw(&grid, RangeFunction::LastOverTime),
            ),
        ] {
            let tree = NativeTree::try_new(node).unwrap();
            let placement =
                regional_placement(&tree, &split_route, FieldKind::Histogram, &[], false).unwrap();
            assert!(
                placement.is_none(),
                "{what} may span regions and stays a raw source"
            );
        }
    }

    /// A proved histogram map runs as the regional producer; without the metadata-drop proof the
    /// map stays on the frontend while its histogram-valued instant prefix is published as a frame.
    #[test]
    fn regional_placement_places_float_and_histogram_prefixes_of_a_histogram_statement() {
        let grid = grid();
        let raw_selection = selection(raw_input_node(0), evaluated(&grid));
        let count = histogram_count_of(raw_selection, &grid);
        let tree = NativeTree::try_new(count.clone()).unwrap();
        let placement =
            regional_placement(&tree, &[proven(true)], FieldKind::Histogram, &[], false)
                .unwrap()
                .expect("a proved histogram map places regionally");
        assert!(placement.at_root(), "the map runs as the regional producer");
        let placement =
            regional_placement(&tree, &[proven(false)], FieldKind::Histogram, &[], false)
                .unwrap()
                .expect("the instant prefix under an unproved map is still placed");
        assert!(!placement.at_root(), "the map stays on the frontend");
        assert_eq!(1, placement.cuts.len(), "the histogram instant is the cut");
        assert!(
            matches!(&placement.cuts[0].node.expr, NativeExpr::Instant { .. }),
            "the cut runs the instant selection, not the map"
        );
        let frontend = placement
            .frontend
            .as_ref()
            .expect("the frontend keeps the unproved map");
        assert!(
            matches!(&frontend.root().expr, NativeExpr::Map { .. }),
            "the frontend keeps the map above the histogram frame"
        );

        // `histogram_count(h) * 2`: both operands answer floats, so no operand can be dropped.
        let tree = NativeTree::try_new(multiplied_by_scalar(count, &grid)).unwrap();
        let placement =
            regional_placement(&tree, &[proven(true)], FieldKind::Histogram, &[], false)
                .unwrap()
                .expect("a binary over floats places regionally");
        assert!(placement.at_root(), "both operands answer floats");

        // A histogram window that drops the metric name needs the key proof.
        for function in [
            RangeFunction::CountOverTime,
            RangeFunction::PresentOverTime,
            RangeFunction::Resets,
            RangeFunction::Changes,
        ] {
            let tree = NativeTree::try_new(window_over_raw(&grid, function)).unwrap();
            let placement =
                regional_placement(&tree, &[proven(true)], FieldKind::Histogram, &[], false)
                    .unwrap()
                    .unwrap_or_else(|| panic!("{function:?} answers floats"));
            assert!(placement.at_root(), "{function:?} answers floats");
            let placement =
                regional_placement(&tree, &[proven(false)], FieldKind::Histogram, &[], false)
                    .unwrap();
            assert!(
                placement.is_none(),
                "{function:?} drops the metric name and needs a key proof"
            );
        }
    }

    /// A window that records histogram annotations stays on the frontend even though its answer is
    /// a float.
    #[test]
    fn regional_placement_keeps_a_histogram_annotation_window_on_the_frontend() {
        let grid = grid();
        let tree = NativeTree::try_new(window_over_raw(&grid, RangeFunction::Deriv)).unwrap();
        let placement =
            regional_placement(&tree, &[proven(true)], FieldKind::Histogram, &[], false).unwrap();
        assert!(
            placement.is_none(),
            "deriv records histogram annotations in the process that runs it"
        );
    }

    /// A binary with a histogram operand stays on the frontend because unsupported pairs record
    /// dropped samples in the process that runs them; its histogram operand is a frame cut.
    #[test]
    fn regional_placement_keeps_a_histogram_binary_on_the_frontend_over_its_frame() {
        let grid = grid();
        let raw_selection = selection(raw_input_node(0), evaluated(&grid));
        let tree = NativeTree::try_new(multiplied_by_scalar(raw_selection, &grid)).unwrap();
        let placement =
            regional_placement(&tree, &[proven(true)], FieldKind::Histogram, &[], false)
                .unwrap()
                .expect("the histogram operand is published as a frame");
        assert!(!placement.at_root(), "the binary stays on the frontend");
        assert_eq!(1, placement.cuts.len());
        assert!(
            matches!(&placement.cuts[0].node.expr, NativeExpr::Instant { .. }),
            "the cut is the histogram operand"
        );
        let frontend = placement
            .frontend
            .as_ref()
            .expect("the frontend keeps the binary");
        assert!(
            matches!(&frontend.root().expr, NativeExpr::Binary { .. }),
            "the binary runs above the frame that records its dropped samples"
        );
    }

    /// A candidate ranking ranks floats; a histogram-valued ranking stays on the frontend over its
    /// histogram frame rather than being ranked in the region.
    #[test]
    fn regional_placement_ranks_only_float_candidates() {
        let grid = grid();
        let count = window_over_raw(&grid, RangeFunction::CountOverTime);
        let tree = NativeTree::try_new(topk_over(count, &grid)).unwrap();
        let placement = regional_placement(&tree, &[proven(true)], FieldKind::Histogram, &[], true)
            .unwrap()
            .expect("a ranking of floats places regionally");
        assert!(
            !placement.at_root(),
            "the frontend keeps the ranking above the region's candidates"
        );
        assert_eq!(1, placement.cuts.len());
        assert!(
            matches!(
                &placement.cuts[0].node.expr,
                NativeExpr::Vector {
                    op: BoundVectorOp::TopK { .. },
                    ..
                }
            ),
            "the region ranks float samples as the candidate"
        );

        let raw_selection = selection(raw_input_node(0), evaluated(&grid));
        let tree = NativeTree::try_new(topk_over(raw_selection, &grid)).unwrap();
        let placement = regional_placement(&tree, &[proven(true)], FieldKind::Histogram, &[], true)
            .unwrap()
            .expect("the histogram prefix under the ranking is a frame cut");
        assert!(
            !placement.at_root(),
            "the frontend keeps the ranking of histograms"
        );
        assert_eq!(1, placement.cuts.len());
        assert!(
            matches!(&placement.cuts[0].node.expr, NativeExpr::Instant { .. }),
            "a ranking of histograms is not a float candidate"
        );
        let frontend = placement
            .frontend
            .as_ref()
            .expect("the frontend keeps the ranking");
        assert!(
            matches!(
                &frontend.root().expr,
                NativeExpr::Vector {
                    op: BoundVectorOp::TopK { .. },
                    ..
                }
            ),
            "the frontend ranks the histogram frame"
        );
    }

    #[test]
    fn a_parameterized_histogram_consumer_is_a_global_consumer() {
        let grid = grid();
        let output = evaluated(&grid);
        let source = NativeNode {
            expr: NativeExpr::Input(BoundInput {
                output: output.clone(),
                source_index: 0,
                ordering: SeriesOrdering::Contiguous,
                time_unit: Default::default(),
            }),
            output: output.clone(),
        };
        let parameterized = NativeNode {
            expr: NativeExpr::ParameterizedHistogram {
                input: Box::new(selection(source, output.clone())),
                op: BoundVectorOp::Histogram(HistogramFunction::Quantile(0.0)),
                parameters: vec![NativeNode {
                    expr: NativeExpr::EvalTime { date: None },
                    output: NativeType::Scalar(Arc::clone(&grid)),
                }],
            },
            output,
        };
        assert!(
            contains_global_consumer(&parameterized),
            "a histogram function with a per-point parameter reads the whole vector"
        );
        assert!(
            contains_global_consumer(&map_over(parameterized)),
            "a pointwise parent must not hide the histogram consumer's gather"
        );
    }

    #[test]
    fn a_fold_that_reads_its_parameter_is_a_global_consumer() {
        let grid = grid();
        let output = evaluated(&grid);
        let source = NativeNode {
            expr: NativeExpr::Input(BoundInput {
                output: output.clone(),
                source_index: 0,
                ordering: SeriesOrdering::Contiguous,
                time_unit: Default::default(),
            }),
            output: output.clone(),
        };
        let fold = NativeNode {
            expr: NativeExpr::ParameterizedAggregate {
                input: Box::new(selection(source.clone(), output.clone())),
                op: BoundAggregate {
                    kind: AggregateKind::Quantile { quantile: 0.0 },
                    group: Grouping::By(Arc::from([])),
                    stage: AggregateStage::Complete,
                    field_kind: FieldKind::Float,
                },
                parameter: Box::new(NativeNode {
                    expr: NativeExpr::EvalTime { date: None },
                    output: NativeType::Scalar(Arc::clone(&grid)),
                }),
            },
            output: output.clone(),
        };
        assert!(
            contains_global_consumer(&fold),
            "a fold that reads its `φ` per point reads the whole vector"
        );
        assert!(
            contains_global_consumer(&map_over(fold)),
            "a pointwise parent must not hide the fold's gather"
        );
        assert!(
            !contains_global_consumer(&map_over(selection(source, output))),
            "a selection is not a whole-vector consumer"
        );
    }

    #[test]
    fn regional_placement_folds_a_subquery_window_when_its_grid_is_no_larger() {
        let input_grid = grid();
        let coarse = point_count_grid(2, 2);
        let equal = point_count_grid(2, 4);
        let wider = point_count_grid(1, 8);
        let routes = [proven_route()];
        let window_tree = |output_grid: &Arc<EvalGrid>| {
            NativeTree::try_new(subquery_window(
                instant_on(&input_grid),
                &input_grid,
                output_grid,
                RangeFunction::MaxOverTime,
            ))
            .unwrap()
        };

        for (output_grid, message) in [
            (
                &coarse,
                "a smaller output grid folds where its input is read",
            ),
            (
                &equal,
                "an equal output grid point count folds on the regions too",
            ),
        ] {
            let placed = regional_placement(
                &window_tree(output_grid),
                &routes,
                FieldKind::Float,
                &[],
                true,
            )
            .unwrap()
            .expect("a proven subquery window places");
            assert!(placed.at_root(), "{message}");
            assert!(placed.cuts.is_empty(), "{message}");
        }

        let placement =
            regional_placement(&window_tree(&wider), &routes, FieldKind::Float, &[], true)
                .unwrap()
                .expect("the inner evaluated prefix still places");
        assert!(
            !placement.at_root(),
            "a wider output grid keeps the inner cut"
        );
        assert!(
            matches!(cuts(&placement).as_slice(), [(0, cut)] if matches!(cut.expr, NativeExpr::Instant { .. })),
            "the boundary is the evaluated input grid the window folds"
        );
        let frontend = placement
            .frontend
            .as_ref()
            .expect("the outer window stays above the cut");
        assert!(matches!(frontend.root().expr, NativeExpr::Window { .. }));
    }

    #[test]
    fn regional_placement_keeps_the_inner_cut_when_a_metadata_drop_is_unsafe() {
        let input_grid = grid();
        let coarse = point_count_grid(2, 2);
        let routes = [SelectorRoute {
            whole_series: true,
            keys_survive_metadata_drop: false,
            ..proven_route()
        }];
        let window_tree = |function| {
            NativeTree::try_new(subquery_window(
                instant_on(&input_grid),
                &input_grid,
                &coarse,
                function,
            ))
            .unwrap()
        };

        let kept = regional_placement(
            &window_tree(RangeFunction::MaxOverTime),
            &routes,
            FieldKind::Float,
            &[],
            true,
        )
        .unwrap()
        .expect("the inner evaluated prefix places without the name");
        assert!(
            !kept.at_root(),
            "a name-dropping window whose keys collide stays above the cut"
        );
        assert!(
            matches!(cuts(&kept).as_slice(), [(0, cut)] if matches!(cut.expr, NativeExpr::Instant { .. })),
            "the inner evaluated grid stays the boundary"
        );

        let kept_name = regional_placement(
            &window_tree(RangeFunction::LastOverTime),
            &routes,
            FieldKind::Float,
            &[],
            true,
        )
        .unwrap()
        .expect("a name-keeping window folds where its input is read");
        assert!(
            kept_name.at_root(),
            "`last_over_time` keeps the name, so no key is dropped"
        );
    }

    #[test]
    fn regional_placement_folds_a_nested_name_keeping_window_chain_by_its_grids() {
        let inner_grid = point_count_grid(60_000, 8);
        let middle_grid = point_count_grid(60_000, 4);
        let coarse = point_count_grid(60_000, 2);
        let routes = [proven_route()];
        let chain = |output_grid: &Arc<EvalGrid>| {
            NativeTree::try_new(subquery_window(
                subquery_window(
                    instant_on(&inner_grid),
                    &inner_grid,
                    &middle_grid,
                    RangeFunction::LastOverTime,
                ),
                &middle_grid,
                output_grid,
                RangeFunction::MaxOverTime,
            ))
            .unwrap()
        };

        let folded = regional_placement(&chain(&coarse), &routes, FieldKind::Float, &[], true)
            .unwrap()
            .expect("a name-keeping window chain places");
        assert!(
            folded.at_root(),
            "each window in the chain shrinks the grid it publishes"
        );
        assert!(folded.cuts.is_empty());

        let tied = regional_placement(&chain(&middle_grid), &routes, FieldKind::Float, &[], true)
            .unwrap()
            .expect("an equal-grid outer window joins the chain");
        assert!(
            tied.at_root(),
            "an outer grid with the same grid point count joins the regional chain"
        );
        assert!(tied.cuts.is_empty());

        let placement =
            regional_placement(&chain(&inner_grid), &routes, FieldKind::Float, &[], true)
                .unwrap()
                .expect("the name-keeping inner window still places");
        assert!(
            !placement.at_root(),
            "an outer grid wider than its input keeps the inner boundary"
        );
        assert!(
            matches!(
                cuts(&placement).as_slice(),
                [(0, cut)]
                    if matches!(&cut.expr, NativeExpr::Window { input, .. }
                        if matches!(input.expr, NativeExpr::Instant { .. }))
            ),
            "the inner window, not the finer evaluated grid it folds, is the boundary"
        );
    }

    #[test]
    fn regional_placement_cuts_a_non_monotonic_window_chain_at_its_cheapest_boundary() {
        let inner_grid = point_count_grid(60_000, 10);
        let wide = point_count_grid(60_000, 100);
        let coarse = point_count_grid(60_000, 2);
        let too_wide = point_count_grid(60_000, 200);
        let middle = point_count_grid(60_000, 20);
        let routes = [proven_route()];
        let chain = |outer_grid: &Arc<EvalGrid>| {
            NativeTree::try_new(subquery_window(
                subquery_window(
                    instant_on(&inner_grid),
                    &inner_grid,
                    &wide,
                    RangeFunction::LastOverTime,
                ),
                &wide,
                outer_grid,
                RangeFunction::MaxOverTime,
            ))
            .unwrap()
        };

        let folded = regional_placement(&chain(&coarse), &routes, FieldKind::Float, &[], true)
            .unwrap()
            .expect("a proven window chain places");
        assert!(
            folded.at_root(),
            "the outer grid is cheaper than the evaluated input grid below the wider window"
        );
        assert!(folded.cuts.is_empty());

        let kept = regional_placement(&chain(&middle), &routes, FieldKind::Float, &[], true)
            .unwrap()
            .expect("a chain with a 20-point outer grid still places");
        assert!(
            !kept.at_root(),
            "a 20-point outer grid does not beat the 10-point evaluated grid"
        );
        assert!(
            matches!(
                cuts(&kept).as_slice(),
                [(0, cut)]
                    if matches!(cut.expr, NativeExpr::Instant { .. })
                        && cut.output.grid().is_some_and(|grid| grid.spec().len == 10)
            ),
            "the cut hands over the evaluated 10-point grid, not the wider window or its 20-point consumer"
        );

        let growing = regional_placement(&chain(&too_wide), &routes, FieldKind::Float, &[], true)
            .unwrap()
            .expect("a chain whose grids only widen still places its cheapest cut");
        assert!(!growing.at_root());
        assert!(
            matches!(cuts(&growing).as_slice(), [(0, cut)] if matches!(cut.expr, NativeExpr::Instant { .. })),
            "no window on the chain beats the evaluated grid, so it stays the boundary"
        );
        let frontend = growing
            .frontend
            .as_ref()
            .expect("both windows stay above the cut");
        assert!(
            matches!(&frontend.root().expr, NativeExpr::Window { input, .. }
                if matches!(&input.expr, NativeExpr::Window { input, .. }
                    if matches!(input.expr, NativeExpr::Input(_)))),
            "the frames enter the inner window first"
        );
    }

    #[test]
    fn regional_placement_tracks_a_deeper_boundary_through_a_filtering_comparison() {
        let inner_grid = point_count_grid(60_000, 10);
        let wide = point_count_grid(60_000, 100);
        let routes = [proven_route()];
        let window = subquery_window(
            instant_on(&inner_grid),
            &inner_grid,
            &wide,
            RangeFunction::LastOverTime,
        );
        let comparison = NativeNode {
            expr: NativeExpr::Binary {
                left: Box::new(window),
                right: Box::new(NativeNode {
                    expr: NativeExpr::Scalar(BoundScalar { value: 0.0 }),
                    output: NativeType::Scalar(Arc::clone(&wide)),
                }),
                matching: BinaryMatching {
                    op: BinaryOp::Gt,
                    return_bool: false,
                    labels: MatchingLabels::Ignoring(Vec::new()),
                    cardinality: Cardinality::OneToOne,
                    fill: FillValues::default(),
                },
            },
            output: evaluated(&wide),
        };
        let placement = regional_placement(
            &NativeTree::try_new(comparison).unwrap(),
            &routes,
            FieldKind::Float,
            &[],
            true,
        )
        .unwrap()
        .expect("the evaluated grid below the comparison places");
        assert!(
            !placement.at_root(),
            "the comparison keeps the boundary the window chose below it"
        );
        assert!(
            matches!(cuts(&placement).as_slice(), [(0, cut)] if matches!(cut.expr, NativeExpr::Instant { .. })),
            "the cut stays at the evaluated grid, not the wider window output"
        );
    }

    #[test]
    fn regional_placement_tracks_a_deeper_boundary_through_a_scalar_on_the_left() {
        let inner_grid = point_count_grid(60_000, 10);
        let wide = point_count_grid(60_000, 100);
        let routes = [proven_route()];
        let window = subquery_window(
            instant_on(&inner_grid),
            &inner_grid,
            &wide,
            RangeFunction::LastOverTime,
        );
        let product = NativeNode {
            expr: NativeExpr::Binary {
                left: Box::new(NativeNode {
                    expr: NativeExpr::Scalar(BoundScalar { value: 2.0 }),
                    output: NativeType::Scalar(Arc::clone(&wide)),
                }),
                right: Box::new(window),
                matching: BinaryMatching {
                    op: BinaryOp::Mul,
                    return_bool: false,
                    labels: MatchingLabels::Ignoring(Vec::new()),
                    cardinality: Cardinality::OneToOne,
                    fill: FillValues::default(),
                },
            },
            output: evaluated(&wide),
        };
        let placement = regional_placement(
            &NativeTree::try_new(product).unwrap(),
            &routes,
            FieldKind::Float,
            &[],
            true,
        )
        .unwrap()
        .expect("the evaluated grid below a scalar-left multiplication places");
        assert!(
            !placement.at_root(),
            "the multiplication keeps the boundary the window chose below it"
        );
        assert!(
            matches!(cuts(&placement).as_slice(), [(0, cut)] if matches!(cut.expr, NativeExpr::Instant { .. })),
            "the cut follows the sample operand, not the scalar on the left"
        );
        let frontend = placement
            .frontend
            .as_ref()
            .expect("the multiplication stays above the cut");
        assert!(
            matches!(&frontend.root().expr, NativeExpr::Binary { left, right, .. }
                if matches!(left.expr, NativeExpr::Scalar(_))
                    && matches!(&right.expr, NativeExpr::Window { input, .. }
                        if matches!(input.expr, NativeExpr::Input(_)))),
            "the frames enter the window to the scalar's right"
        );
    }

    #[test]
    fn regional_placement_keeps_the_inner_cut_when_the_outer_window_reads_across_series() {
        let input_grid = grid();
        let coarse = point_count_grid(2, 2);
        // `max_over_time(rate(x[5m])[1h:15s])`: the raw window below makes the outer window read
        // across series, so no region may run the outer window and the inner window stays the cut.
        let inner = NativeNode {
            expr: NativeExpr::Window {
                input: Box::new(raw_input_node(0)),
                op: BoundWindow {
                    function: RangeFunction::Rate,
                    window: RangeWindow {
                        range_ms: 300_000,
                        offset_ms: 0,
                        anchor_ms: None,
                        modifier: None,
                    },
                    input_grid: None,
                    output_grid: Arc::clone(&input_grid),
                },
            },
            output: evaluated(&input_grid),
        };
        let tree = NativeTree::try_new(subquery_window(
            inner,
            &input_grid,
            &coarse,
            RangeFunction::MaxOverTime,
        ))
        .unwrap();
        assert!(
            !region_local_segment(tree.root()),
            "the outer window folds an input that may hand over fragments"
        );
        let placement = regional_placement(&tree, &[proven_route()], FieldKind::Float, &[], true)
            .unwrap()
            .expect("the inner raw window still places");
        assert!(!placement.at_root());
        assert!(
            matches!(cuts(&placement).as_slice(), [(0, cut)] if matches!(cut.expr, NativeExpr::Window { .. })),
            "the raw window stays the regional boundary"
        );
    }

    #[test]
    fn regional_placement_leaves_an_unproven_subquery_window_alone() {
        let input_grid = grid();
        let coarse = point_count_grid(2, 2);
        let tree = NativeTree::try_new(subquery_window(
            instant_on(&input_grid),
            &input_grid,
            &coarse,
            RangeFunction::MaxOverTime,
        ))
        .unwrap();
        let placement = regional_placement(
            &tree,
            &[SelectorRoute {
                keys_survive_metadata_drop: true,
                ..Default::default()
            }],
            FieldKind::Float,
            &[],
            true,
        )
        .unwrap();
        assert!(
            placement.is_none(),
            "a route that may split a series has no per-series prefix to place"
        );
    }

    #[test]
    fn regional_placement_propagates_a_subquery_window_proof_through_pointwise_chain() {
        let input_grid = grid();
        let coarse = point_count_grid(2, 2);
        let routes = [proven_route()];
        let window = |output_grid: &Arc<EvalGrid>| {
            subquery_window(
                instant_on(&input_grid),
                &input_grid,
                output_grid,
                RangeFunction::MaxOverTime,
            )
        };

        let placed = regional_placement(
            &NativeTree::try_new(map_over(window(&coarse))).unwrap(),
            &routes,
            FieldKind::Float,
            &[],
            true,
        )
        .unwrap()
        .expect("a pointwise parent keeps the window's proof");
        assert!(placed.at_root(), "the map folds with the window it wraps");

        let aggregate = |output_grid: &Arc<EvalGrid>| NativeNode {
            expr: NativeExpr::Aggregate {
                input: Box::new(map_over(window(output_grid))),
                op: BoundAggregate {
                    kind: AggregateKind::Sum,
                    group: Grouping::By(Arc::from([])),
                    stage: AggregateStage::Complete,
                    field_kind: FieldKind::Float,
                },
            },
            output: evaluated(output_grid),
        };
        let gathered = regional_placement(
            &NativeTree::try_new(aggregate(&coarse)).unwrap(),
            &routes,
            FieldKind::Float,
            &[],
            true,
        )
        .unwrap()
        .expect("the per-series prefix below the aggregate places");
        assert!(!gathered.at_root());
        let frontend = gathered
            .frontend
            .as_ref()
            .expect("the aggregate gathers in the frontend");
        assert!(matches!(frontend.root().expr, NativeExpr::Aggregate { .. }));
        assert_eq!(gathered.cuts.len(), 1);
        assert!(
            matches!(&gathered.cuts[0].node.expr, NativeExpr::Map { input, .. } if matches!(input.expr, NativeExpr::Window { .. })),
            "the cut is the map over the outer window, not the inner evaluated grid"
        );

        let wider = point_count_grid(1, 8);
        let gathered_inner = regional_placement(
            &NativeTree::try_new(aggregate(&wider)).unwrap(),
            &routes,
            FieldKind::Float,
            &[],
            true,
        )
        .unwrap()
        .expect("the inner evaluated prefix still places below the aggregate");
        assert!(
            matches!(cuts(&gathered_inner).as_slice(), [(0, cut)] if matches!(cut.expr, NativeExpr::Instant { .. })),
            "a wider output grid keeps the inner cut in a nested placement as well"
        );
    }
}
