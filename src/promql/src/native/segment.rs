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
use common_query::series_frame::raw_series_frame_schema_with_ordering;
use common_telemetry::warn;
use datafusion::arrow::datatypes::{DataType as ArrowDataType, Field, TimeUnit as ArrowTimeUnit};
use datafusion::common::{DFSchema, DFSchemaRef};
use datafusion::error::DataFusionError;
use datafusion::logical_expr::{Extension, LogicalPlan, UserDefinedLogicalNodeCore};
use datatypes::data_type::DataType as _;
use datatypes::series::SeriesOrdering;
use datatypes::series::frame::{FrameContent, FrameLabelMode, SeriesFrameDeclaration};
use datatypes::series::time::EvalGrid;
use store_api::region_engine::RawLabelSource;

use crate::extension_plan::{
    FieldKind, FusedOutputFormat, FusedSeries, FusedSeriesBinding, InputLocality, RawSeriesSource,
    RowSeriesSource, input_locality, tree_source_fields,
};
use crate::native::plan::native_tree_supported;
use crate::native::plan::{
    BoundInput, InstantValue, METRIC_NAME, MapOp, NativeExpr, NativeNode, NativeTree, NativeType,
    reads_across_series,
};
use crate::vector_match::Cardinality;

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

/// The operand whose partitioning passes through this operation. A scalar read from a
/// different series is a dependency, not a broadcast available on every partition.
fn pointwise_input(
    expr: &NativeExpr,
    data_free: impl Fn(usize, &NativeNode) -> bool,
) -> Option<(usize, &NativeNode)> {
    match expr {
        NativeExpr::Map { input, .. } | NativeExpr::Timestamp { input } => Some((0, input)),
        NativeExpr::ParameterizedMap {
            input, parameters, ..
        } if parameters
            .iter()
            .enumerate()
            .all(|(index, child)| data_free(index + 1, child)) =>
        {
            Some((0, input))
        }
        NativeExpr::Binary {
            left,
            right,
            matching,
        } if matching.cardinality == Cardinality::OneToOne => match (&left.output, &right.output) {
            (NativeType::Scalar(_), NativeType::Samples(_)) if data_free(0, left) => {
                Some((1, right))
            }
            (NativeType::Samples(_), NativeType::Scalar(_)) if data_free(1, right) => {
                Some((0, left))
            }
            _ => None,
        },
        _ => None,
    }
}

/// A whole statement uses the direct frame producer. Otherwise each cut replaces the
/// corresponding selector occurrence in `frontend`, keeping source indices stable.
pub struct RegionalPlacement {
    frontend: Option<NativeTree>,
    cuts: Vec<(usize, NativeNode)>,
}

/// What a prepared selector's scan proves about keeping its stored series identities distinct
/// after a metadata-label drop.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum KeyDropSafety {
    /// Every tag and key column is an ordinary non-nullable column, so a drop that removes empty
    /// label values keeps stored series distinct.
    Injective,
    /// No metadata label is a tag or key column, but a nullable key can hold `NULL` in one series
    /// and `''` in another: a metadata-label-only drop keeps them apart, one that drops empty
    /// values does not.
    MetadataLabelsOnly,
    /// A metadata label is a tag or key column, so even a metadata-label-only drop can fold two
    /// stored series.
    #[default]
    Unproven,
}

impl KeyDropSafety {
    fn keys_survive_metadata_drop(self) -> bool {
        self == Self::Injective
    }

    fn metadata_labels_keep_keys_apart(self) -> bool {
        self != Self::Unproven
    }

    /// The proof shared by two scans read together.
    pub fn combine(self, other: Self) -> Self {
        if self == Self::Injective && other == Self::Injective {
            Self::Injective
        } else if self != Self::Unproven && other != Self::Unproven {
            Self::MetadataLabelsOnly
        } else {
            Self::Unproven
        }
    }
}

/// What one selector occurrence proved for regional placement.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct SelectorRoute {
    /// Every series of the scan stays complete inside one region.
    pub whole_series: bool,
    /// The scan's key columns keep stored series distinct after a metadata drop.
    pub keys: KeyDropSafety,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Placement {
    DataFree,
    Raw(usize),
    Evaluated(usize),
    NotRegionLocal,
}

fn route_keys(routes: &[SelectorRoute], source: usize) -> KeyDropSafety {
    routes
        .get(source)
        .map_or(KeyDropSafety::default(), |route| route.keys)
}

/// Keeps a pointwise operation in a region prefix only while the scan's keys keep the output
/// identities distinct. A value that reads no source has no stored identity to fold.
fn identity_preserving_placement(
    placement: Placement,
    routes: &[SelectorRoute],
    keeps_identities: impl Fn(KeyDropSafety) -> bool,
) -> Placement {
    match placement {
        Placement::DataFree => Placement::DataFree,
        Placement::Evaluated(source) if keeps_identities(route_keys(routes, source)) => placement,
        _ => Placement::NotRegionLocal,
    }
}

/// Places a float or native histogram tree, cutting each safe per-series prefix into a regional
/// producer. A canonical merge keeps to the frontend over the prefix it reads. `routes` is indexed
/// by selector occurrence. `kind` is what the statement's value fields carry. Returns `None` if
/// there is no safe export; construction failures are errors.
pub fn regional_placement(
    tree: &NativeTree,
    routes: &[SelectorRoute],
    kind: FieldKind,
) -> datafusion::common::Result<Option<RegionalPlacement>> {
    fn fold(
        node: &NativeNode,
        routes: &[SelectorRoute],
        kind: FieldKind,
        cuts: &mut Vec<(usize, NativeNode)>,
    ) -> (NativeNode, Placement) {
        stacker::maybe_grow(256 * 1024, 4 * 1024 * 1024, || {
            fold_within_stack(node, routes, kind, cuts)
        })
    }

    fn fold_within_stack(
        node: &NativeNode,
        routes: &[SelectorRoute],
        kind: FieldKind,
        cuts: &mut Vec<(usize, NativeNode)>,
    ) -> (NativeNode, Placement) {
        let children = node
            .expr
            .children()
            .into_iter()
            .map(|child| fold(child, routes, kind, cuts))
            .collect::<Vec<_>>();
        let child_placement = |index: usize| {
            children
                .get(index)
                .map_or(Placement::NotRegionLocal, |(_, placement)| *placement)
        };
        let placement = match &node.expr {
            NativeExpr::Input(input)
                if routes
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
                    if op.value != InstantValue::Timestamp
                        || route_keys(routes, source).keys_survive_metadata_drop()
                    {
                        Placement::Evaluated(source)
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
                    if !op.function.drops_metric_name()
                        || route_keys(routes, source).metadata_labels_keep_keys_apart() =>
                {
                    Placement::Evaluated(source)
                }
                _ => Placement::NotRegionLocal,
            },
            NativeExpr::Map { op, .. }
                if op.ops.iter().any(|op| matches!(op, MapOp::Histogram(_))) =>
            {
                // A native histogram kernel removes the metric name and keeps empty tag values,
                // so a nullable key still tells stored series apart.
                identity_preserving_placement(child_placement(0), routes, |keys| {
                    keys.metadata_labels_keep_keys_apart()
                })
            }
            NativeExpr::Map { op, .. } if op.ops.iter().any(|op| matches!(op, MapOp::Math(_))) => {
                identity_preserving_placement(child_placement(0), routes, |keys| {
                    keys.keys_survive_metadata_drop()
                })
            }
            // A label rewrite can collapse two series onto one canonical label set, so the
            // canonical boundary that judges that overlap stays above it.
            NativeExpr::Map { .. } => Placement::NotRegionLocal,
            NativeExpr::Timestamp { .. } => {
                identity_preserving_placement(child_placement(0), routes, |keys| {
                    keys.keys_survive_metadata_drop()
                })
            }
            NativeExpr::ParameterizedMap { parameters, .. }
                if parameters
                    .iter()
                    .enumerate()
                    .all(|(index, _)| child_placement(index + 1) == Placement::DataFree) =>
            {
                identity_preserving_placement(child_placement(0), routes, |keys| {
                    keys.keys_survive_metadata_drop()
                })
            }
            // A histogram binary records dropped-sample annotations in the process that runs it
            // and may normalize metadata labels; keep it on the frontend and cut its operands only.
            NativeExpr::Binary { .. } if kind == FieldKind::Histogram => Placement::NotRegionLocal,
            NativeExpr::Binary { matching, .. }
                if !matching.op.is_comparison() || matching.return_bool =>
            {
                match pointwise_input(&node.expr, |index, _| {
                    child_placement(index) == Placement::DataFree
                }) {
                    Some((index, _)) => {
                        identity_preserving_placement(child_placement(index), routes, |keys| {
                            keys.keys_survive_metadata_drop()
                        })
                    }
                    None => Placement::NotRegionLocal,
                }
            }
            expr if exportable(node) => pointwise_input(expr, |index, _| {
                child_placement(index) == Placement::DataFree
            })
            .map_or(Placement::NotRegionLocal, |(index, _)| {
                child_placement(index)
            }),
            _ => Placement::NotRegionLocal,
        };
        let children = children
            .into_iter()
            .map(|(child, location)| {
                // A raw source alone never crosses an evaluated boundary. Only the first
                // incompatible parent commits a pending region, independently for each input.
                if placement == Placement::NotRegionLocal
                    && let Placement::Evaluated(source) = location
                {
                    let input = frame_input(source, &child.output);
                    cuts.push((source, child));
                    input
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

    let mut cuts = Vec::new();
    let (root, placement) = fold(tree.root(), routes, kind, &mut cuts);
    if matches!(placement, Placement::Evaluated(_)) {
        return Ok(Some(RegionalPlacement {
            frontend: None,
            cuts,
        }));
    }
    if cuts.is_empty() {
        return Ok(None);
    }
    let frontend = NativeTree::try_new(root).map_err(|error| {
        DataFusionError::Context(
            "cannot rebuild the frontend tree after regional placement".to_string(),
            Box::new(error),
        )
    })?;
    Ok(Some(RegionalPlacement {
        frontend: Some(frontend),
        cuts,
    }))
}

pub fn independent_scan_pair(root: &NativeNode) -> bool {
    let (left, right) = match &root.expr {
        NativeExpr::Binary { left, right, .. } => match (&left.expr, &right.expr) {
            (NativeExpr::Scalar(_), NativeExpr::Scalar(_)) => return false,
            (NativeExpr::Scalar(_), _) => return independent_scan_pair(right),
            (_, NativeExpr::Scalar(_)) => return independent_scan_pair(left),
            _ => (left, right),
        },
        NativeExpr::Map { input, .. } => return independent_scan_pair(input),
        NativeExpr::Set { left, right, .. } => {
            return scan_operand(left) && scan_operand(right);
        }
        NativeExpr::Info { base, info, .. } => {
            return pointwise_operand(base) && pointwise_operand(info);
        }
        _ => return false,
    };

    scan_operand(left) && scan_operand(right)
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

/// Whether a segment over `node` can run inside a region. Shared by `segment_tree` and the
/// `FusedSeries` arm of `Categorizer::check_extension_plan`; a cut that fails it reads its inputs'
/// series frames instead of a bare scan.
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

fn find_input_node(node: &NativeNode, source_index: usize) -> Option<&BoundInput> {
    node.inputs()
        .into_iter()
        .find(|input| input.source_index == source_index)
}

/// Whether `plan` is the typed empty input of a discovered selector that matched no table: an
/// `EmptyRelation` declaring the raw explicit-label frame.
pub fn is_empty_discovered_input(plan: &LogicalPlan) -> bool {
    let LogicalPlan::EmptyRelation(relation) = plan else {
        return false;
    };
    if relation.produce_one_row {
        return false;
    }
    let Ok(declaration) = SeriesFrameDeclaration::parse(relation.schema.as_arrow()) else {
        return false;
    };
    if declaration.content() != FrameContent::Raw
        || declaration.labels() != FrameLabelMode::Explicit
    {
        return false;
    }
    let Ok(frame) = raw_series_frame_schema_with_ordering(
        declaration.series(),
        &RawLabelSource::Explicit,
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
            || is_empty_discovered_input(&child)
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
        for (index, node) in cuts {
            let Some(child) = children.get(index) else {
                return Err(DataFusionError::Internal(format!(
                    "regional cut source {index} is out of range for {} child plans",
                    children.len()
                )));
            };
            let LogicalPlan::Extension(extension) = child else {
                return Ok(None);
            };
            let Some(source) = extension.node.as_any().downcast_ref::<RawSeriesSource>() else {
                return Ok(None);
            };
            let inputs = source.inputs();
            let [scan] = inputs.as_slice() else {
                return Ok(None);
            };
            if source.merges_label_sets() || !matches!(scan, LogicalPlan::TableScan(_)) {
                return Ok(None);
            }
            let scan = (*scan).clone();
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
            let Some((metric, time_index, scan_tags)) = per_source.get(index) else {
                return Err(DataFusionError::Internal(format!(
                    "regional cut source {index} is out of range for {} prepared sources",
                    per_source.len()
                )));
            };
            let binding = FusedSeriesBinding {
                grid: fused_publish_grid(local.root(), grid),
                time_index: time_index.clone(),
                tags: scan_tags.clone(),
                metric_name: metric.clone(),
            };
            let Some(plan) = frame_segment(local, binding, vec![scan]).map_err(|error| {
                DataFusionError::Context(
                    format!("cannot build regional segment over source {index}"),
                    Box::new(error),
                )
            })?
            else {
                return Ok(None);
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
        // One binding cannot describe several sources, so each child gets its own
        // explicit-label source.
        let source_fields = tree_source_fields(&tree).ok()?;
        let mut children = Vec::with_capacity(sources.len());
        for (local_index, &source_index) in sources.iter().enumerate() {
            let scan = scans.get(local_index)?;
            if is_sourced_plan(scan) {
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
/// through [`FieldNames`] and [`RootSchema`].
#[allow(clippy::too_many_arguments, clippy::type_complexity)]
pub fn segment_tree(
    promql: Arc<str>,
    tree: &NativeTree,
    children: &[LogicalPlan],
    source_tags: &[Vec<String>],
    bare_scans: &[LogicalPlan],
    per_source: &[(Option<Arc<str>>, String, Vec<String>)],
    grid: &Arc<EvalGrid>,
    time_index: &str,
    tags: &[String],
    metric: &Option<Arc<str>>,
    format: FusedOutputFormat,
    canonical_segmentation: bool,
    root_kind: FieldKind,
    remote_raw_boundary: bool,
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
                remote_raw_boundary,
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
                && !remote_raw_boundary
                && region_local_segment(cut)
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
        BoundVectorOp, BoundWindow, Grouping, InstantValue, MapOp,
    };
    use crate::range_eval::{RangeFunction, RangeWindow};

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

    fn table_raw_source(name: &str) -> LogicalPlan {
        LogicalPlan::Extension(Extension {
            node: Arc::new(
                RawSeriesSource::try_new(
                    Arc::from("cpu"),
                    vec!["host".to_string()],
                    vec!["value".to_string()],
                    table_scan(name),
                )
                .unwrap(),
            ),
        })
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

    fn evaluated_source_node(grid: &Arc<EvalGrid>, source_index: usize) -> NativeNode {
        let raw = NativeType::Samples(Arc::new(SeriesSchema {
            fields: vec![FieldSpec {
                name: Arc::from("value"),
            }]
            .into(),
            eval_grid: None,
        }));
        let source = NativeNode {
            expr: NativeExpr::Input(BoundInput {
                output: raw.clone(),
                source_index,
                ordering: SeriesOrdering::Contiguous,
                time_unit: Default::default(),
            }),
            output: raw,
        };
        selection(source, evaluated(grid))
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
        LogicalPlan::Extension(Extension {
            node: Arc::new(
                RawSeriesSource::try_new(
                    Arc::from("cpu"),
                    vec!["host".to_string()],
                    vec!["value".to_string()],
                    empty_input(),
                )
                .unwrap(),
            ),
        })
    }

    fn segment_over(child: LogicalPlan, grid: &Arc<EvalGrid>) -> LogicalPlan {
        let raw = NativeType::Samples(Arc::new(SeriesSchema {
            fields: vec![FieldSpec {
                name: Arc::from("value"),
            }]
            .into(),
            eval_grid: None,
        }));
        let source = NativeNode {
            expr: NativeExpr::Input(BoundInput {
                output: raw.clone(),
                source_index: 0,
                ordering: SeriesOrdering::Contiguous,
                time_unit: Default::default(),
            }),
            output: raw,
        };
        let node = selection(source, evaluated(grid));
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
        plan
    }

    fn segment_child(plan: LogicalPlan) -> LogicalPlan {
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
        let error = frame_segment(scalar, binding.clone(), vec![table_raw_source("a")])
            .expect_err("a scalar segment cannot declare a frame schema");
        assert!(error.to_string().contains("scalar root"), "{error}");

        let raw = NativeType::Samples(Arc::new(SeriesSchema {
            fields: vec![FieldSpec {
                name: Arc::from("value"),
            }]
            .into(),
            eval_grid: None,
        }));
        let raw_tree = NativeTree::try_new(NativeNode {
            expr: NativeExpr::Input(BoundInput {
                output: raw.clone(),
                source_index: 0,
                ordering: SeriesOrdering::Contiguous,
                time_unit: Default::default(),
            }),
            output: raw,
        })
        .unwrap();
        assert!(
            frame_segment(raw_tree, binding, vec![table_raw_source("a")])
                .expect("an unsupported tree is not an error")
                .is_none()
        );
    }

    #[test]
    fn into_frontend_rejects_a_length_mismatch_and_an_out_of_range_cut() {
        let grid = grid();
        let mut children = vec![table_raw_source("a")];
        let mut source_tags = vec![vec!["host".to_string()], vec!["host".to_string()]];
        let mismatch = RegionalPlacement {
            frontend: Some(NativeTree::try_new(scalar_node(&grid)).unwrap()),
            cuts: Vec::new(),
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
            cuts: vec![(1, evaluated_source_node(&grid, 1))],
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
            ),
            (
                Some(Arc::from("cpu")),
                "ts".to_string(),
                vec!["host".to_string()],
            ),
        ];
        let placement = RegionalPlacement {
            frontend: Some(NativeTree::try_new(scalar_node(&grid)).unwrap()),
            cuts: vec![
                (0, evaluated_source_node(&grid, 0)),
                (1, scalar_node(&grid)),
            ],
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
        assert!(is_sourced_plan(&row));
        assert!(is_sourced_plan(&raw));
        assert!(is_sourced_plan(&union));
        assert!(!is_sourced_plan(&table));

        assert_eq!(segment_child(segment_over(row.clone(), &grid)), row);
        assert_eq!(segment_child(segment_over(raw.clone(), &grid)), raw);
        assert_eq!(segment_child(segment_over(union.clone(), &grid)), union);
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

    fn proven(keys: KeyDropSafety) -> SelectorRoute {
        SelectorRoute {
            whole_series: true,
            keys,
        }
    }

    #[test]
    fn regional_placement_evaluates_an_instant_prefix_over_proven_raw_input() {
        let grid = grid();
        let instant = selection(raw_input_node(0), evaluated(&grid));
        let tree = NativeTree::try_new(instant).unwrap();
        let placement =
            regional_placement(&tree, &[proven(KeyDropSafety::Injective)], FieldKind::Float)
                .unwrap()
                .expect("an instant selection over a proven raw input places in the region");
        assert!(
            placement.at_root(),
            "the whole per-series instant prefix is one regional producer"
        );
        assert!(placement.cuts.is_empty());
    }

    #[test]
    fn regional_placement_keeps_a_nullable_key_window_and_stops_below_a_normalizing_map() {
        let grid = grid();
        let rate = NativeTree::try_new(window_over_raw(&grid, RangeFunction::Rate)).unwrap();
        let placement = regional_placement(
            &rate,
            &[proven(KeyDropSafety::MetadataLabelsOnly)],
            FieldKind::Float,
        )
        .unwrap()
        .expect("a window preserves empty label values, so a nullable key stays distinct");
        assert!(
            placement.at_root(),
            "the nullable-key window runs as the regional producer"
        );

        let mapped =
            NativeTree::try_new(map_over(selection(raw_input_node(0), evaluated(&grid)))).unwrap();
        let placement = regional_placement(
            &mapped,
            &[proven(KeyDropSafety::MetadataLabelsOnly)],
            FieldKind::Float,
        )
        .unwrap()
        .expect("the instant prefix is still placed below the map");
        assert!(
            !placement.at_root(),
            "a math map drops empty label values, so the nullable-key scan must not evaluate it"
        );
        assert_eq!(
            1,
            placement.cuts.len(),
            "the instant prefix is cut out as the regional producer"
        );

        let placement = regional_placement(
            &mapped,
            &[proven(KeyDropSafety::Injective)],
            FieldKind::Float,
        )
        .unwrap()
        .expect("a non-nullable key is proved for the map");
        assert!(
            placement.at_root(),
            "a map over a proved scan stays one regional producer"
        );
    }

    #[test]
    fn regional_placement_keeps_histogram_prefixes_under_conservative_upper_nodes() {
        let grid = grid();
        let raw_selection = selection(raw_input_node(0), evaluated(&grid));
        let histogram_map = || NativeNode {
            expr: NativeExpr::Map {
                input: Box::new(raw_selection.clone()),
                op: BoundMap {
                    ops: vec![MapOp::Histogram(NativeHistogramFunction::Count)].into(),
                },
            },
            output: evaluated(&grid),
        };

        // A histogram range window that records annotations keeps them on the frontend even when
        // its key proof would allow a regional prefix.
        for function in [
            RangeFunction::Rate,
            RangeFunction::Increase,
            RangeFunction::Delta,
            RangeFunction::Irate,
            RangeFunction::Idelta,
            RangeFunction::AvgOverTime,
            RangeFunction::MinOverTime,
            RangeFunction::MaxOverTime,
            RangeFunction::SumOverTime,
            RangeFunction::StddevOverTime,
            RangeFunction::StdvarOverTime,
            RangeFunction::QuantileOverTime(0.5),
            RangeFunction::Deriv,
            RangeFunction::PredictLinear(1.0),
            RangeFunction::DoubleExponentialSmoothing {
                smoothing: 0.5,
                trend: 0.5,
            },
        ] {
            let tree = NativeTree::try_new(window_over_raw(&grid, function)).unwrap();
            let placement = regional_placement(
                &tree,
                &[proven(KeyDropSafety::MetadataLabelsOnly)],
                FieldKind::Histogram,
            )
            .unwrap();
            assert!(
                placement.is_none(),
                "{function:?} records histogram annotations and stays on the frontend"
            );
        }

        // A histogram window that records no annotation stays in the region under the same key
        // proof a float window has.
        for function in [
            RangeFunction::CountOverTime,
            RangeFunction::PresentOverTime,
            RangeFunction::LastOverTime,
            RangeFunction::FirstOverTime,
            RangeFunction::Resets,
            RangeFunction::Changes,
            RangeFunction::MadOverTime,
            RangeFunction::TsOfFirstOverTime,
            RangeFunction::TsOfLastOverTime,
            RangeFunction::TsOfMinOverTime,
            RangeFunction::TsOfMaxOverTime,
        ] {
            let tree = NativeTree::try_new(window_over_raw(&grid, function)).unwrap();
            let placement = regional_placement(
                &tree,
                &[proven(KeyDropSafety::MetadataLabelsOnly)],
                FieldKind::Histogram,
            )
            .unwrap()
            .unwrap_or_else(|| panic!("{function:?} records no annotation and places regionally"));
            assert!(
                placement.at_root(),
                "{function:?} runs as the regional producer over a nullable ordinary key"
            );
        }
        for function in [
            RangeFunction::CountOverTime,
            RangeFunction::PresentOverTime,
            RangeFunction::Resets,
            RangeFunction::Changes,
        ] {
            let tree = NativeTree::try_new(window_over_raw(&grid, function)).unwrap();
            let placement = regional_placement(
                &tree,
                &[proven(KeyDropSafety::Unproven)],
                FieldKind::Histogram,
            )
            .unwrap();
            assert!(
                placement.is_none(),
                "{function:?} still needs a key proof because it drops the metric name"
            );
        }

        // A histogram count removes only the metric name, so a nullable key map still preserves
        // its series identities and stays one regional producer.
        let map = NativeTree::try_new(histogram_map()).unwrap();
        let placement = regional_placement(
            &map,
            &[proven(KeyDropSafety::MetadataLabelsOnly)],
            FieldKind::Histogram,
        )
        .unwrap()
        .expect("a native histogram map keeps a nullable key apart");
        assert!(
            placement.at_root(),
            "the histogram map runs as the regional producer over a nullable ordinary key"
        );
        let placement = regional_placement(
            &map,
            &[proven(KeyDropSafety::Unproven)],
            FieldKind::Histogram,
        )
        .unwrap()
        .expect("the instant prefix below an unproved histogram map is still placed");
        assert!(!placement.at_root());
        assert_eq!(1, placement.cuts.len());

        // Upper histogram binaries and evaluated-input windows stay on the frontend, while the
        // instant selection below them is cut out as the regional producer.
        let binary = NativeNode {
            expr: NativeExpr::Binary {
                left: Box::new(raw_selection.clone()),
                right: Box::new(scalar_node(&grid)),
                matching: crate::vector_match::BinaryMatching {
                    op: crate::vector_match::BinaryOp::Mul,
                    cardinality: Cardinality::OneToOne,
                    labels: crate::vector_match::MatchingLabels::Ignoring(Vec::new()),
                    return_bool: false,
                    fill: crate::vector_match::FillValues::default(),
                },
            },
            output: evaluated(&grid),
        };
        let binary = NativeTree::try_new(binary).unwrap();
        let placement = regional_placement(
            &binary,
            &[proven(KeyDropSafety::Injective)],
            FieldKind::Histogram,
        )
        .unwrap()
        .expect("the instant prefix under a histogram binary is still placed");
        assert!(
            !placement.at_root(),
            "a histogram binary stays on the frontend"
        );
        assert_eq!(1, placement.cuts.len());

        let window = NativeNode {
            expr: NativeExpr::Window {
                input: Box::new(raw_selection),
                op: BoundWindow {
                    function: RangeFunction::MaxOverTime,
                    window: RangeWindow {
                        range_ms: 600_000,
                        offset_ms: 0,
                        anchor_ms: None,
                        modifier: None,
                    },
                    input_grid: Some(Arc::clone(&grid)),
                    output_grid: Arc::clone(&grid),
                },
            },
            output: evaluated(&grid),
        };
        let window = NativeTree::try_new(window).unwrap();
        let placement = regional_placement(
            &window,
            &[proven(KeyDropSafety::Injective)],
            FieldKind::Histogram,
        )
        .unwrap()
        .expect("the instant prefix under a subquery histogram window is still placed");
        assert!(
            !placement.at_root(),
            "a histogram subquery window stays on the frontend"
        );
        assert_eq!(1, placement.cuts.len());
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
}
