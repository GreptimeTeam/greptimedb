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

use datafusion::common::DFSchema;
use datatypes::series::SeriesOrdering;
use datatypes::series::aggregate_state::{AggregateStateKind, StateComponent};
use datatypes::series::samples::{FieldSpec, SeriesSchema};
use datatypes::series::time::{EvalGrid, GridSpec};

use super::{
    AggregateKind, AggregateStage, BoundAggregate, BoundInput, BoundInstant, BoundMap, BoundScalar,
    BoundVectorOp, BoundWindow, Grouping, InstantValue, MapOp, NativeExpr, NativeNode, NativeTree,
    NativeType, ParameterizedOp, aggregate_state_binding, duplicates_canonical_labels,
    fused_output_tags, isolated_candidate_ranking, leaves_a_drop_to_the_storage_keys,
    native_node_supported, reads_across_series, unifies_its_own_contributions,
};
use crate::extension_plan::FieldKind;
use crate::extension_plan::{FusedSeries, FusedSeriesBinding, InputLocality};
use crate::histogram_eval::NativeHistogramFunction;
use crate::info::InfoSelector;
use crate::map::MathOp;
use crate::range_eval::{RangeFunction, RangeModifier, RangeWindow};
use crate::vector_match::{
    BinaryMatching, BinaryOp, Cardinality, FillValues, MatchingLabels, SetOp,
};

fn grid(start: i64, step: i64, len: u64) -> Arc<EvalGrid> {
    Arc::new(EvalGrid::try_new(GridSpec::try_new(start, step, len).unwrap()).unwrap())
}

fn evaluated(
    schema_fields: Arc<[datatypes::series::samples::FieldSpec]>,
    grid: Arc<EvalGrid>,
) -> NativeType {
    NativeType::Samples(Arc::new(SeriesSchema {
        fields: schema_fields,
        eval_grid: Some(grid),
    }))
}

/// `count` fields named `f0`, `f1`, ..., which is the layout a multi-field source has.
fn fields(count: usize) -> Arc<[FieldSpec]> {
    (0..count)
        .map(|index| FieldSpec {
            name: Arc::from(format!("f{index}")),
        })
        .collect::<Vec<_>>()
        .into()
}

fn raw() -> NativeType {
    NativeType::Samples(Arc::new(SeriesSchema {
        fields: Arc::new([]),
        eval_grid: None,
    }))
}

fn input() -> NativeNode {
    let output = raw();
    NativeNode {
        expr: NativeExpr::Input(BoundInput {
            output: output.clone(),
            source_index: 0,
            ordering: SeriesOrdering::KeyThenTime,
            time_unit: Default::default(),
        }),
        output,
    }
}

fn input_on(grid: Arc<EvalGrid>) -> NativeNode {
    let output = evaluated(Arc::new([]), grid);
    NativeNode {
        expr: NativeExpr::Input(BoundInput {
            output: output.clone(),
            source_index: 0,
            ordering: SeriesOrdering::Contiguous,
            time_unit: Default::default(),
        }),
        output,
    }
}

/// A scan of `count` fields.
fn input_with_fields(count: usize) -> NativeNode {
    let output = NativeType::Samples(Arc::new(SeriesSchema {
        fields: fields(count),
        eval_grid: None,
    }));
    NativeNode {
        expr: NativeExpr::Input(BoundInput {
            output: output.clone(),
            source_index: 0,
            ordering: SeriesOrdering::KeyThenTime,
            time_unit: Default::default(),
        }),
        output,
    }
}

/// A scan of raw samples whose chunks of different series may interleave.
fn interleaved_input() -> NativeNode {
    let output = raw();
    NativeNode {
        expr: NativeExpr::Input(BoundInput {
            output: output.clone(),
            source_index: 0,
            ordering: SeriesOrdering::Interleaved,
            time_unit: Default::default(),
        }),
        output,
    }
}

/// A constant scalar, which is a scalar type evaluated on the statement's grid.
fn scalar_on(value: f64, grid: Arc<EvalGrid>) -> NativeNode {
    NativeNode {
        expr: NativeExpr::Scalar(BoundScalar { value }),
        output: NativeType::Scalar(grid),
    }
}

/// The grid a state node is indexed on.
fn state_grid(node: &NativeNode) -> Arc<EvalGrid> {
    let NativeType::AggregateState(schema) = &node.output else {
        unreachable!("expected aggregate state")
    };
    Arc::clone(&schema.grid)
}

fn partial_aggregate(inner: NativeNode) -> NativeNode {
    let grid = inner
        .output
        .grid()
        .expect("a partial aggregate consumes an evaluated vector")
        .clone();
    NativeNode {
        expr: NativeExpr::Aggregate {
            input: Box::new(inner),
            op: BoundAggregate {
                kind: AggregateKind::Sum,
                group: Grouping::By(Arc::new(["job".into()])),
                stage: AggregateStage::Partial,
                field_kind: FieldKind::Float,
            },
        },
        output: NativeType::AggregateState(Arc::new(super::AggregateStateSchema {
            group: Grouping::By(Arc::new(["job".into()])),
            kind: datatypes::series::aggregate_state::AggregateStateKind::Sum,
            components: Arc::from([
                datatypes::series::aggregate_state::StateComponent::Value,
                datatypes::series::aggregate_state::StateComponent::Compensation,
            ]),
            accumulators: Arc::new([]),
            grid,
        })),
    }
}

fn final_aggregate(state: NativeNode) -> NativeNode {
    let grid = state_grid(&state);
    NativeNode {
        expr: NativeExpr::Aggregate {
            input: Box::new(state),
            op: BoundAggregate {
                kind: AggregateKind::Sum,
                group: Grouping::By(Arc::new(["job".into()])),
                stage: AggregateStage::Final,
                field_kind: FieldKind::Float,
            },
        },
        output: evaluated(Arc::new([]), grid),
    }
}

fn window_over(inner: NativeNode, input_grid: Option<Arc<EvalGrid>>) -> NativeNode {
    window_on(inner, input_grid, grid(0, 60_000, 4))
}

/// An instant selection over `inner` reporting the sample it read, which keeps its identity.
fn instant_sample(inner: NativeNode, out: Arc<EvalGrid>) -> NativeNode {
    NativeNode {
        expr: NativeExpr::Instant {
            input: Box::new(inner),
            op: BoundInstant {
                lookback_ms: 300_000,
                offset_ms: 0,
                at_ms: None,
                value: InstantValue::Sample,
                output_grid: Arc::clone(&out),
            },
        },
        output: evaluated(fields(1), out),
    }
}

/// A window over `inner` whose function keeps the metric name, so it hands its input's identity on.
fn keeping_window_fields(inner: NativeNode, out: Arc<EvalGrid>, count: usize) -> NativeNode {
    NativeNode {
        expr: NativeExpr::Window {
            input: Box::new(inner),
            op: BoundWindow {
                function: RangeFunction::LastOverTime,
                window: RangeWindow {
                    range_ms: 300_000,
                    offset_ms: 0,
                    anchor_ms: None,
                    modifier: None,
                },
                input_grid: None,
                output_grid: Arc::clone(&out),
            },
        },
        output: evaluated(fields(count), out),
    }
}

/// A window over `inner` that produces `count` fields on `out`, so a consumer of it can be given a
/// layout the window itself holds legally.
fn window_fields(inner: NativeNode, out: Arc<EvalGrid>, count: usize) -> NativeNode {
    NativeNode {
        expr: NativeExpr::Window {
            input: Box::new(inner),
            op: BoundWindow {
                function: RangeFunction::Rate,
                window: RangeWindow {
                    range_ms: 300_000,
                    offset_ms: 0,
                    anchor_ms: None,
                    modifier: None,
                },
                input_grid: None,
                output_grid: Arc::clone(&out),
            },
        },
        output: evaluated(fields(count), out),
    }
}

/// A window over `inner` that produces `out`, so two windows can be given the same grid.
fn window_on(
    inner: NativeNode,
    input_grid: Option<Arc<EvalGrid>>,
    out: Arc<EvalGrid>,
) -> NativeNode {
    NativeNode {
        expr: NativeExpr::Window {
            input: Box::new(inner),
            op: BoundWindow {
                function: RangeFunction::Rate,
                window: RangeWindow {
                    range_ms: 300_000,
                    offset_ms: 0,
                    anchor_ms: None,
                    modifier: None,
                },
                input_grid,
                output_grid: Arc::clone(&out),
            },
        },
        output: evaluated(Arc::new([]), out),
    }
}

/// A window folding `quantile_over_time` with a φ read at every point, as
/// `quantile_over_time(scalar(a), m[5m])` is bound.
fn parameterized_window_on(
    inner: NativeNode,
    out: Arc<EvalGrid>,
    parameter: NativeNode,
) -> NativeNode {
    let fields = inner
        .output
        .samples()
        .expect("a window reads samples")
        .fields
        .clone();
    NativeNode {
        expr: NativeExpr::ParameterizedWindow {
            input: Box::new(inner),
            op: BoundWindow {
                function: RangeFunction::QuantileOverTime(0.0),
                window: RangeWindow {
                    range_ms: 300_000,
                    offset_ms: 0,
                    anchor_ms: None,
                    modifier: None,
                },
                input_grid: None,
                output_grid: Arc::clone(&out),
            },
            parameter: Box::new(parameter),
        },
        output: evaluated(fields, out),
    }
}

/// A scan of one field whose chunks are already evaluated, such as a subquery's inner result.
fn evaluated_field_input(source_index: usize, out: Arc<EvalGrid>) -> NativeNode {
    let output = evaluated(fields(1), out);
    NativeNode {
        expr: NativeExpr::Input(BoundInput {
            output: output.clone(),
            source_index,
            ordering: SeriesOrdering::Contiguous,
            time_unit: Default::default(),
        }),
        output,
    }
}

/// `scalar(v)` over the evaluated vector `inner`, which answers one value per grid point.
fn scalar_of_on(inner: NativeNode) -> NativeNode {
    let out = inner.output.grid().expect("scalar() reads a grid").clone();
    NativeNode {
        expr: NativeExpr::ScalarOf {
            input: Box::new(inner),
        },
        output: NativeType::Scalar(out),
    }
}

fn map_over(inner: NativeNode) -> NativeNode {
    let out = inner.output.grid().expect("a map needs a grid").clone();
    NativeNode {
        expr: NativeExpr::Map {
            input: Box::new(inner),
            op: BoundMap {
                ops: Arc::new([MapOp::Math(MathOp::Abs)]),
            },
        },
        output: evaluated(Arc::new([]), out),
    }
}

/// An aggregate over `inner` reporting `out`, folding it with `kind`, `group` and `stage` as
/// written.
fn aggregate_with(
    inner: NativeNode,
    out: Arc<EvalGrid>,
    kind: AggregateKind,
    group: Grouping,
    stage: AggregateStage,
) -> NativeNode {
    NativeNode {
        output: evaluated(fields(inner_field_count(&inner)), Arc::clone(&out)),
        expr: NativeExpr::Aggregate {
            input: Box::new(inner),
            // These fixtures describe numeric folds; a histogram one names the kind itself.
            op: BoundAggregate {
                kind,
                group,
                stage,
                field_kind: FieldKind::Float,
            },
        },
    }
}

fn add() -> BinaryMatching {
    BinaryMatching {
        op: BinaryOp::Add,
        return_bool: false,
        labels: MatchingLabels::Ignoring(Vec::new()),
        cardinality: Cardinality::OneToOne,
        fill: FillValues::default(),
    }
}

#[test]
fn parameterized_topk_validates_scalar_and_grid() {
    let out = grid(0, 60_000, 4);
    let vector = map_over(window_on(input(), None, Arc::clone(&out)));
    let make = |parameter, op| NativeNode {
        expr: NativeExpr::ParameterizedTopK {
            input: Box::new(vector.clone()),
            op,
            parameter: Box::new(parameter),
        },
        output: vector.output.clone(),
    };
    let op = BoundVectorOp::TopK {
        k: 0.0,
        top: true,
        group: Grouping::By(Arc::from([])),
    };
    assert!(
        make(scalar_on(1.0, Arc::clone(&out)), op.clone())
            .validate()
            .is_ok()
    );
    assert!(
        make(scalar_on(1.0, grid(0, 30_000, 8)), op.clone())
            .validate()
            .is_err()
    );
    assert!(make(vector.clone(), op.clone()).validate().is_err());
    assert!(
        make(
            scalar_on(1.0, out),
            BoundVectorOp::LimitK {
                k: 1.0,
                group: Grouping::By(Arc::from([]))
            }
        )
        .validate()
        .is_err()
    );
}

/// The executor only answers samples here, so a deserialized tree declaring a scalar must not pass.
#[test]
fn a_parameterized_histogram_produces_samples() {
    use crate::histogram_eval::HistogramFunction;

    let out = grid(0, 60_000, 4);
    let vector = map_over(window_on(input(), None, Arc::clone(&out)));
    let make = |output| NativeNode {
        expr: NativeExpr::ParameterizedHistogram {
            input: Box::new(vector.clone()),
            op: BoundVectorOp::Histogram(HistogramFunction::Quantile(0.0)),
            parameters: vec![scalar_on(0.9, Arc::clone(&out))],
        },
        output,
    };
    assert!(make(vector.output.clone()).validate().is_ok());
    let error = make(NativeType::Scalar(Arc::clone(&out)))
        .validate()
        .unwrap_err();
    assert!(
        error.to_string().contains("does not produce samples"),
        "{error}"
    );
}

/// A window folding a φ read at every point validates, is admitted, and is placed above the scans it
/// reads: its parameter is answered from a whole vector.
#[test]
fn a_parameterized_window_reads_its_parameter_across_series() {
    let out = grid(0, 60_000, 4);
    let parameter = scalar_of_on(evaluated_field_input(1, Arc::clone(&out)));
    let node = parameterized_window_on(input(), Arc::clone(&out), parameter);
    node.validate().expect("a per-point window is a legal tree");
    assert!(
        native_node_supported(&node),
        "the admission predicate refuses a tree `validate` admits"
    );
    assert!(
        reads_across_series(&node),
        "a window folding a parameter read from a whole vector is not region-local"
    );
    // A window whose φ is a constant is the plain `Window`; binding one here would leave the
    // parameter's chunk unread.
    let literal =
        parameterized_window_on(input(), Arc::clone(&out), scalar_on(0.5, Arc::clone(&out)));
    let error = literal
        .validate()
        .expect_err("a fold that can never read its parameter was admitted");
    assert!(
        error.to_string().contains("not a literal"),
        "the literal parameter was refused for another reason: {error}"
    );
    assert!(
        !native_node_supported(&literal),
        "the admission predicate admits a tree `validate` refuses"
    );
    // Only `quantile_over_time` reads a parameter per point.
    let mut other = parameterized_window_on(
        input(),
        Arc::clone(&out),
        scalar_of_on(evaluated_field_input(1, Arc::clone(&out))),
    );
    let NativeExpr::ParameterizedWindow { op, .. } = &mut other.expr else {
        unreachable!()
    };
    op.function = RangeFunction::SumOverTime;
    let error = other
        .validate()
        .expect_err("a fold without a parameter was admitted");
    assert!(
        error.to_string().contains("reads no parameter"),
        "the fold was refused for another reason: {error}"
    );
}

/// A parameter that reads no data is still classified across series: that is the placement policy
/// keeping a dynamic φ above the regions, not a whole-vector read.
#[test]
fn a_data_free_parameter_window_reads_across_series() {
    let out = grid(0, 60_000, 4);
    let parameter = NativeNode {
        expr: NativeExpr::Binary {
            left: Box::new(NativeNode {
                expr: NativeExpr::EvalTime { date: None },
                output: NativeType::Scalar(Arc::clone(&out)),
            }),
            right: Box::new(scalar_on(120.0, Arc::clone(&out))),
            matching: add(),
        },
        output: NativeType::Scalar(Arc::clone(&out)),
    };
    let node = parameterized_window_on(input(), Arc::clone(&out), parameter);
    assert!(
        reads_across_series(&node),
        "a per-point fold is classified across series by placement policy"
    );
    assert!(
        matches!(
            crate::extension_plan::input_locality(&node),
            InputLocality::SinglePartition
        ),
        "a per-point fold is placed on one partition by policy"
    );
    assert!(
        !crate::native::segment::region_local_segment(&node),
        "a per-point fold must not run inside a region"
    );
}

/// A literal hands over no chunk, so the fold would wait for a `φ` that never arrives.
#[test]
fn a_literal_quantile_parameter_is_refused() {
    let out = grid(0, 60_000, 4);
    let vector = map_over(window_on(input(), None, Arc::clone(&out)));
    let node = |parameter: NativeNode| NativeNode {
        expr: NativeExpr::ParameterizedAggregate {
            input: Box::new(vector.clone()),
            op: BoundAggregate {
                kind: AggregateKind::Quantile { quantile: 0.0 },
                group: Grouping::By(Arc::from([])),
                stage: AggregateStage::Complete,
                field_kind: FieldKind::Float,
            },
            parameter: Box::new(parameter),
        },
        output: vector.output.clone(),
    };
    let literal = node(scalar_on(0.5, Arc::clone(&out)));
    let error = literal
        .validate()
        .expect_err("a fold that can never read its parameter was admitted");
    assert!(
        error.to_string().contains("not a literal"),
        "the literal parameter was refused for another reason: {error}"
    );
    assert!(
        !native_node_supported(&literal),
        "the admission predicate admits a tree `validate` refuses"
    );
    assert!(
        node(NativeNode {
            expr: NativeExpr::EvalTime { date: None },
            output: NativeType::Scalar(Arc::clone(&out)),
        })
        .validate()
        .is_ok()
    );
}

#[test]
fn binary_histogram_float_kind_matches_supported_operations() {
    use crate::extension_plan::FieldKind;

    let histogram = input_on(grid(0, 60_000, 1));
    let float = NativeNode {
        expr: NativeExpr::Timestamp {
            input: Box::new(histogram.clone()),
        },
        output: histogram.output.clone(),
    };
    for (left, op, right, expected) in [
        (
            &histogram,
            BinaryOp::Mul,
            &float,
            Some(FieldKind::Histogram),
        ),
        (
            &float,
            BinaryOp::Mul,
            &histogram,
            Some(FieldKind::Histogram),
        ),
        (
            &histogram,
            BinaryOp::Div,
            &float,
            Some(FieldKind::Histogram),
        ),
        (&float, BinaryOp::Div, &histogram, Some(FieldKind::Float)),
        (&histogram, BinaryOp::Add, &float, Some(FieldKind::Float)),
        (&histogram, BinaryOp::Sub, &float, Some(FieldKind::Float)),
        (
            &histogram,
            BinaryOp::Add,
            &histogram,
            Some(FieldKind::Histogram),
        ),
        (
            &histogram,
            BinaryOp::Sub,
            &histogram,
            Some(FieldKind::Histogram),
        ),
        (
            &histogram,
            BinaryOp::Mul,
            &histogram,
            Some(FieldKind::Float),
        ),
        (
            &histogram,
            BinaryOp::Div,
            &histogram,
            Some(FieldKind::Float),
        ),
        (&float, BinaryOp::Add, &float, Some(FieldKind::Float)),
    ] {
        let node = NativeNode {
            expr: NativeExpr::Binary {
                left: Box::new(left.clone()),
                right: Box::new(right.clone()),
                matching: BinaryMatching { op, ..add() },
            },
            output: histogram.output.clone(),
        };
        assert_eq!(
            node.output_field_kind(Some(FieldKind::Histogram)),
            expected,
            "{op:?}"
        );
    }
}

#[test]
fn binary_arithmetic_field_kind_matrix() {
    use super::binary_output_field_kind;
    use crate::extension_plan::FieldKind::{Float, Histogram};

    for op in [
        BinaryOp::Add,
        BinaryOp::Sub,
        BinaryOp::Mul,
        BinaryOp::Div,
        BinaryOp::Mod,
        BinaryOp::Pow,
        BinaryOp::Atan2,
    ] {
        let histogram_pair = if matches!(op, BinaryOp::Add | BinaryOp::Sub) {
            Histogram
        } else {
            Float
        };
        let histogram_float = if matches!(op, BinaryOp::Mul | BinaryOp::Div) {
            Histogram
        } else {
            Float
        };
        let float_histogram = if op == BinaryOp::Mul {
            Histogram
        } else {
            Float
        };
        for (left, right, expected) in [
            (Float, Float, Float),
            (Histogram, Histogram, histogram_pair),
            (Histogram, Float, histogram_float),
            (Float, Histogram, float_histogram),
        ] {
            assert_eq!(
                binary_output_field_kind(left, right, op, false, FillValues::default()),
                Some(expected),
                "{left:?} {op:?} {right:?}"
            );
        }
    }
}

#[test]
fn binary_arithmetic_field_kind_accounts_for_fill() {
    use super::binary_output_field_kind;
    use crate::extension_plan::FieldKind::{Float, Histogram};

    let absent = FillValues::default();
    let left = FillValues {
        lhs: Some(2.0),
        rhs: None,
    };
    let right = FillValues {
        lhs: None,
        rhs: Some(2.0),
    };
    let both = FillValues {
        lhs: Some(2.0),
        rhs: Some(2.0),
    };
    for (op, fill, expected) in [
        (BinaryOp::Mul, absent, Float),
        (BinaryOp::Mul, left, Histogram),
        (BinaryOp::Mul, right, Histogram),
        (BinaryOp::Mul, both, Histogram),
        (BinaryOp::Div, absent, Float),
        (BinaryOp::Div, left, Float),
        (BinaryOp::Div, right, Histogram),
        (BinaryOp::Div, both, Histogram),
        (BinaryOp::Add, both, Histogram),
        (BinaryOp::Sub, both, Histogram),
        (BinaryOp::Mod, both, Float),
        (BinaryOp::Pow, both, Float),
        (BinaryOp::Atan2, both, Float),
    ] {
        assert_eq!(
            binary_output_field_kind(Histogram, Histogram, op, false, fill),
            Some(expected),
            "{op:?} {fill:?}"
        );
        let histogram = input_on(grid(0, 60_000, 1));
        let node = NativeNode {
            expr: NativeExpr::Binary {
                left: Box::new(histogram.clone()),
                right: Box::new(histogram.clone()),
                matching: BinaryMatching { op, fill, ..add() },
            },
            output: histogram.output.clone(),
        };
        assert_eq!(
            node.output_field_kind(Some(Histogram)),
            Some(expected),
            "{op:?} {fill:?}"
        );
    }

    // A comparison over two kinds emits no sample whatever the fill says.
    assert_eq!(
        binary_output_field_kind(Histogram, Float, BinaryOp::Mul, false, left),
        None
    );
    assert_eq!(
        binary_output_field_kind(Float, Histogram, BinaryOp::Mul, false, right),
        None
    );
    assert_eq!(
        binary_output_field_kind(Histogram, Float, BinaryOp::Add, false, left),
        Some(Float)
    );
    assert_eq!(
        binary_output_field_kind(Histogram, Float, BinaryOp::Mul, false, absent),
        Some(Histogram)
    );
    assert_eq!(
        binary_output_field_kind(Histogram, Histogram, BinaryOp::Eq, false, both),
        Some(Histogram)
    );
    assert_eq!(
        binary_output_field_kind(Histogram, Float, BinaryOp::Eq, false, both),
        Some(Float)
    );
    assert_eq!(
        binary_output_field_kind(Histogram, Float, BinaryOp::Eq, true, both),
        Some(Float)
    );
}

/// The kernel skips every mixed-kind comparison pair (`vector_match::elem_binop`), so the column is
/// the empty float layout.
#[test]
fn binary_comparison_names_a_mixed_pair_as_a_float() {
    use super::binary_output_field_kind;
    use crate::extension_plan::FieldKind::{Float, Histogram};

    for op in [
        BinaryOp::Eq,
        BinaryOp::Ne,
        BinaryOp::Gt,
        BinaryOp::Lt,
        BinaryOp::Ge,
        BinaryOp::Le,
    ] {
        assert_eq!(
            binary_output_field_kind(Histogram, Float, op, false, FillValues::default()),
            Some(Float),
            "{op:?} a histogram compared with a float"
        );
        assert_eq!(
            binary_output_field_kind(Float, Histogram, op, false, FillValues::default()),
            Some(Float),
            "{op:?} a float compared with a histogram"
        );
        assert_eq!(
            binary_output_field_kind(Histogram, Histogram, op, false, FillValues::default()),
            Some(Histogram),
            "{op:?} two histograms"
        );
        assert_eq!(
            binary_output_field_kind(Float, Float, op, false, FillValues::default()),
            Some(Float),
            "{op:?} two floats"
        );
        assert_eq!(
            binary_output_field_kind(Histogram, Float, op, true, FillValues::default()),
            Some(Float),
            "{op:?} with `bool`"
        );
    }

    let histogram = input_on(grid(0, 60_000, 1));
    let float = NativeNode {
        expr: NativeExpr::Timestamp {
            input: Box::new(histogram.clone()),
        },
        output: histogram.output.clone(),
    };
    for (left, right) in [(&histogram, &float), (&float, &histogram)] {
        let node = NativeNode {
            expr: NativeExpr::Binary {
                left: Box::new(left.clone()),
                right: Box::new(right.clone()),
                matching: BinaryMatching {
                    op: BinaryOp::Gt,
                    ..add()
                },
            },
            output: histogram.output.clone(),
        };
        assert_eq!(
            node.output_field_kind(Some(FieldKind::Histogram)),
            Some(FieldKind::Float)
        );
    }
}

#[test]
fn vector_operation_field_kinds_follow_what_each_op_answers() {
    use crate::extension_plan::FieldKind::{Float, Histogram};
    use crate::histogram_eval::HistogramFunction;
    use crate::select::SortOrder;

    let out = grid(0, 60_000, 4);
    let group = || Grouping::By(Arc::new([]));
    let vector_of = |op| NativeNode {
        expr: NativeExpr::Vector {
            input: Box::new(window_fields(input_with_fields(1), Arc::clone(&out), 1)),
            op,
        },
        output: evaluated(fields(1), Arc::clone(&out)),
    };
    for (op, expected) in [
        (
            BoundVectorOp::TopK {
                k: 1.0,
                top: true,
                group: group(),
            },
            Histogram,
        ),
        (
            BoundVectorOp::LimitK {
                k: 1.0,
                group: group(),
            },
            Histogram,
        ),
        (BoundVectorOp::LimitRatio { ratio: 0.5 }, Histogram),
        (BoundVectorOp::Sort(SortOrder::Asc), Histogram),
        (
            BoundVectorOp::Sort(SortOrder::ByLabel(vec![Arc::from("job")])),
            Histogram,
        ),
        (
            BoundVectorOp::Absent {
                labels: datatypes::series::SeriesLabels::try_new(None, Vec::new()).unwrap(),
            },
            Float,
        ),
        (
            BoundVectorOp::Histogram(HistogramFunction::Quantile(0.5)),
            Float,
        ),
        (
            BoundVectorOp::Histogram(HistogramFunction::Fraction {
                lower: 0.0,
                upper: 1.0,
            }),
            Float,
        ),
        (
            BoundVectorOp::CountValues {
                label: Arc::from("v"),
                group: group(),
            },
            Float,
        ),
    ] {
        let node = vector_of(op);
        node.validate().unwrap_or_else(|error| panic!("{error}"));
        assert_eq!(
            node.output_field_kind(Some(Histogram)),
            Some(expected),
            "{:?}",
            node.expr
        );
    }
}

#[test]
fn info_keeps_the_kind_of_its_base() {
    let out = grid(0, 60_000, 4);
    let info = NativeNode {
        expr: NativeExpr::Instant {
            input: Box::new(input_with_fields(1)),
            op: BoundInstant {
                lookback_ms: 300_000,
                offset_ms: 0,
                at_ms: None,
                value: InstantValue::InfoTimestamp,
                output_grid: Arc::clone(&out),
            },
        },
        output: evaluated(fields(1), Arc::clone(&out)),
    };
    let node = NativeNode {
        expr: NativeExpr::Info {
            base: Box::new(window_fields(input_with_fields(1), Arc::clone(&out), 1)),
            info: Box::new(info),
            selector: InfoSelector {
                name_matchers: Vec::new(),
                data_labels: Vec::new(),
                keep_unmatched: true,
            },
        },
        output: evaluated(fields(1), out),
    };
    node.validate().unwrap_or_else(|error| panic!("{error}"));
    assert_eq!(
        node.output_field_kind(Some(FieldKind::Histogram)),
        Some(FieldKind::Histogram)
    );
    assert_eq!(
        node.output_field_kind(Some(FieldKind::Float)),
        Some(FieldKind::Float)
    );
}

#[test]
fn parameterized_map_keeps_the_kind_of_its_input() {
    let out = grid(0, 60_000, 4);
    let vector = window_fields(input_with_fields(1), Arc::clone(&out), 1);
    for (op, parameters) in [
        (
            ParameterizedOp::Round,
            vec![scalar_on(1.0, Arc::clone(&out))],
        ),
        (
            ParameterizedOp::ClampMin,
            vec![scalar_on(1.0, Arc::clone(&out))],
        ),
    ] {
        let node = NativeNode {
            expr: NativeExpr::ParameterizedMap {
                input: Box::new(vector.clone()),
                op,
                parameters,
            },
            output: evaluated(fields(1), Arc::clone(&out)),
        };
        node.validate()
            .unwrap_or_else(|error| panic!("{op:?}: {error}"));
        assert_eq!(
            node.output_field_kind(Some(FieldKind::Histogram)),
            Some(FieldKind::Histogram),
            "{op:?}"
        );
    }
    let node = NativeNode {
        expr: NativeExpr::ParameterizedMap {
            input: Box::new(scalar_on(1.0, Arc::clone(&out))),
            op: ParameterizedOp::MaxOf,
            parameters: vec![scalar_on(2.0, Arc::clone(&out))],
        },
        output: NativeType::Scalar(out),
    };
    node.validate().unwrap_or_else(|error| panic!("{error}"));
    assert_eq!(
        node.output_field_kind(Some(FieldKind::Histogram)),
        Some(FieldKind::Float)
    );
}

#[test]
fn merge_rejects_raw_and_mismatched_input_shapes() {
    let raw_merge = NativeNode {
        expr: NativeExpr::Merge {
            input: Box::new(input()),
        },
        output: evaluated(Arc::new([]), grid(0, 60_000, 4)),
    };
    assert!(raw_merge.validate().is_err());

    let output_grid = grid(0, 60_000, 4);
    let supported = [
        input_on(Arc::clone(&output_grid)),
        window_over(
            input_on(Arc::clone(&output_grid)),
            Some(Arc::clone(&output_grid)),
        ),
        map_over(input_on(Arc::clone(&output_grid))),
    ];
    for inner in supported {
        let merge = NativeNode {
            expr: NativeExpr::Merge {
                input: Box::new(inner),
            },
            output: evaluated(Arc::new([]), Arc::clone(&output_grid)),
        };
        assert!(
            merge.validate().is_ok(),
            "{}",
            merge.validate().unwrap_err()
        );
        assert!(reads_across_series(&merge));
    }

    let inner = window_over(
        input_on(Arc::clone(&output_grid)),
        Some(Arc::clone(&output_grid)),
    );
    assert!(
        inner.validate().is_ok(),
        "{}",
        inner.validate().unwrap_err()
    );
    let wrong_grid = NativeNode {
        expr: NativeExpr::Merge {
            input: Box::new(inner.clone()),
        },
        output: evaluated(Arc::new([]), grid(1, 60_000, 4)),
    };
    let grid_error = wrong_grid.validate().unwrap_err();
    assert!(grid_error.to_string().contains("grid"), "{grid_error}");

    let wrong_fields = NativeNode {
        expr: NativeExpr::Merge {
            input: Box::new(inner),
        },
        output: evaluated(fields(1), output_grid),
    };
    let fields_error = wrong_fields.validate().unwrap_err();
    assert!(fields_error.to_string().contains("field"), "{fields_error}");
}

#[test]
fn a_map_cannot_consume_raw_samples() {
    let node = NativeNode {
        expr: NativeExpr::Map {
            input: Box::new(input()),
            op: BoundMap {
                ops: Arc::new([MapOp::Math(MathOp::Abs)]),
            },
        },
        output: evaluated(Arc::new([]), grid(0, 60_000, 4)),
    };
    let error = node.validate().unwrap_err();
    assert!(error.to_string().contains("an evaluated vector"), "{error}");
}

#[test]
fn timestamp_requires_evaluated_vector_and_preserves_its_layout() {
    let evaluated_input = window_over(input(), None);
    let node = NativeNode {
        expr: NativeExpr::Timestamp {
            input: Box::new(evaluated_input.clone()),
        },
        output: evaluated_input.output.clone(),
    };
    assert!(node.validate().is_ok());
    let raw = NativeNode {
        expr: NativeExpr::Timestamp {
            input: Box::new(input()),
        },
        output: evaluated(Arc::new([]), grid(0, 60_000, 4)),
    };
    assert!(
        raw.validate()
            .unwrap_err()
            .to_string()
            .contains("evaluated vector")
    );
}

#[test]
fn a_map_cannot_consume_a_scalar() {
    let out = grid(0, 60_000, 4);
    let node = NativeNode {
        expr: NativeExpr::Map {
            input: Box::new(scalar_on(1.0, Arc::clone(&out))),
            op: BoundMap {
                ops: Arc::new([MapOp::Math(MathOp::Abs)]),
            },
        },
        output: evaluated(Arc::new([]), out),
    };
    let error = node.validate().unwrap_err();
    assert!(error.to_string().contains("not a scalar"), "{error}");
}

#[test]
fn a_map_needs_an_operation() {
    let inner = window_over(input(), None);
    let out = inner.output.grid().unwrap().clone();
    let node = NativeNode {
        expr: NativeExpr::Map {
            input: Box::new(inner),
            op: BoundMap { ops: Arc::new([]) },
        },
        output: evaluated(Arc::new([]), out),
    };
    let error = node.validate().unwrap_err();
    assert!(error.to_string().contains("no operation"), "{error}");
}

#[test]
fn a_map_cannot_change_the_field_count() {
    let inner = window_over(input(), None);
    let out = inner.output.grid().unwrap().clone();
    let node = NativeNode {
        expr: NativeExpr::Map {
            input: Box::new(inner),
            op: BoundMap {
                ops: Arc::new([MapOp::Math(MathOp::Abs)]),
            },
        },
        output: evaluated(
            Arc::new([datatypes::series::samples::FieldSpec {
                name: Arc::from("value"),
            }]),
            out,
        ),
    };
    let error = node.validate().unwrap_err();
    assert!(
        error
            .to_string()
            .contains("a map declares 1 field(s) but its input provides 0"),
        "{error}"
    );
}

#[test]
fn a_window_cannot_change_the_field_count() {
    let inner = window_over(input(), None);
    let out = inner.output.grid().unwrap().clone();
    let node = NativeNode {
        expr: NativeExpr::Window {
            input: Box::new(inner),
            op: BoundWindow {
                function: RangeFunction::Rate,
                window: RangeWindow {
                    range_ms: 30_000,
                    offset_ms: 0,
                    anchor_ms: None,
                    modifier: None,
                },
                input_grid: Some(Arc::clone(&out)),
                output_grid: Arc::clone(&out),
            },
        },
        output: evaluated(
            Arc::new([datatypes::series::samples::FieldSpec {
                name: Arc::from("value"),
            }]),
            out,
        ),
    };
    let error = node.validate().unwrap_err();
    assert!(
        error
            .to_string()
            .contains("a window declares 1 field(s) but its input provides 0"),
        "{error}"
    );
}

#[test]
fn an_instant_selection_cannot_change_the_field_count() {
    let out = grid(0, 60_000, 4);
    let node = NativeNode {
        expr: NativeExpr::Instant {
            input: Box::new(input_with_fields(2)),
            op: BoundInstant {
                lookback_ms: 300_000,
                offset_ms: 0,
                at_ms: None,
                value: InstantValue::Sample,
                output_grid: Arc::clone(&out),
            },
        },
        output: evaluated(fields(1), out),
    };
    let error = node.validate().unwrap_err();
    assert!(
        error
            .to_string()
            .contains("an instant selection declares 1 field(s) but its input provides 2"),
        "{error}"
    );
}

#[test]
fn an_instant_selection_reads_raw_samples() {
    let out = grid(0, 60_000, 4);
    let node = NativeNode {
        expr: NativeExpr::Instant {
            input: Box::new(window_over(input(), None)),
            op: BoundInstant {
                lookback_ms: 300_000,
                offset_ms: 0,
                at_ms: None,
                value: InstantValue::Sample,
                output_grid: Arc::clone(&out),
            },
        },
        output: evaluated(Arc::new([]), out),
    };
    let error = node.validate().unwrap_err();
    assert!(error.to_string().contains("reads evaluated"), "{error}");
}

#[test]
fn an_instant_selection_cannot_consume_state() {
    let out = grid(0, 60_000, 4);
    let node = NativeNode {
        expr: NativeExpr::Instant {
            input: Box::new(partial_aggregate(window_on(
                input(),
                None,
                Arc::clone(&out),
            ))),
            op: BoundInstant {
                lookback_ms: 300_000,
                offset_ms: 0,
                at_ms: None,
                value: InstantValue::Sample,
                output_grid: Arc::clone(&out),
            },
        },
        output: evaluated(Arc::new([]), out),
    };
    let error = node.validate().unwrap_err();
    assert!(error.to_string().contains("aggregate state"), "{error}");
}

#[test]
fn a_window_checks_its_declared_input_grid() {
    let inner_grid = grid(0, 60_000, 4);
    let other_grid = grid(0, 30_000, 8);
    let node = window_over(input_on(inner_grid), Some(other_grid));
    let error = node.validate().unwrap_err();
    assert!(
        error
            .to_string()
            .contains("input grid is not the input's grid"),
        "{error}"
    );
}

#[test]
fn a_window_cannot_read_interleaved_input() {
    let error = window_over(interleaved_input(), None)
        .validate()
        .unwrap_err();
    assert!(
        error
            .to_string()
            .contains("interleaved chunks cannot be fed to it"),
        "{error}"
    );
}

#[test]
fn an_instant_selection_cannot_read_interleaved_input() {
    let out = grid(0, 60_000, 4);
    let node = NativeNode {
        expr: NativeExpr::Instant {
            input: Box::new(interleaved_input()),
            op: BoundInstant {
                lookback_ms: 300_000,
                offset_ms: 0,
                at_ms: None,
                value: InstantValue::Sample,
                output_grid: Arc::clone(&out),
            },
        },
        output: evaluated(Arc::new([]), out),
    };
    let error = node.validate().unwrap_err();
    assert!(
        error
            .to_string()
            .contains("interleaved chunks cannot be fed to it"),
        "{error}"
    );
    // The map itself is well-typed; only validating its input finds the interleaved scan.
    let error = NativeTree::try_new(map_over(node)).unwrap_err();
    assert!(
        error
            .to_string()
            .contains("interleaved chunks cannot be fed to it"),
        "{error}"
    );
}

#[test]
fn a_window_reads_a_non_empty_range() {
    let mut node = window_over(input(), None);
    let NativeExpr::Window { op, .. } = &mut node.expr else {
        unreachable!("a window tree has a window root")
    };
    op.window.range_ms = 0;
    let error = node.validate().unwrap_err();
    assert!(error.to_string().contains("empty range"), "{error}");
}

#[test]
fn a_window_checks_its_output_grid() {
    let mut node = window_over(input(), None);
    let NativeExpr::Window { op, .. } = &mut node.expr else {
        unreachable!("a window tree has a window root")
    };
    op.output_grid = grid(0, 30_000, 8);
    let error = node.validate().unwrap_err();
    assert!(
        error
            .to_string()
            .contains("declares a grid its output does not carry"),
        "{error}"
    );
}

#[test]
fn a_window_cannot_consume_state() {
    let out = grid(0, 60_000, 4);
    let node = window_on(
        partial_aggregate(window_on(input(), None, Arc::clone(&out))),
        None,
        grid(0, 60_000, 4),
    );
    let error = node.validate().unwrap_err();
    assert!(error.to_string().contains("aggregate state"), "{error}");
}

#[test]
fn a_window_cannot_consume_a_scalar() {
    let out = grid(0, 60_000, 4);
    let node = window_on(
        scalar_on(1.0, Arc::clone(&out)),
        Some(out),
        grid(0, 60_000, 4),
    );
    let error = node.validate().unwrap_err();
    assert!(error.to_string().contains("not a scalar"), "{error}");
}

#[test]
fn a_binary_operation_rejects_two_grids() {
    let left = window_over(input(), None);
    let left_grid = left.output.grid().unwrap().clone();
    let right = window_on(input(), None, grid(0, 30_000, 8));
    let node = NativeNode {
        expr: NativeExpr::Binary {
            left: Box::new(left),
            right: Box::new(right),
            matching: add(),
        },
        output: evaluated(Arc::new([]), left_grid),
    };
    let error = node.validate().unwrap_err();
    assert!(error.to_string().contains("different grids"), "{error}");
}

/// The kernel aligns operands by `EvalGrid::spec` (`vector_match::same_grid`), not by allocation.
#[test]
fn a_binary_operation_aligns_separately_allocated_equal_specs() {
    let node = NativeNode {
        expr: NativeExpr::Binary {
            left: Box::new(window_on(input(), None, grid(0, 60_000, 4))),
            right: Box::new(window_on(input(), None, grid(0, 60_000, 4))),
            matching: add(),
        },
        output: evaluated(Arc::new([]), grid(0, 60_000, 4)),
    };
    assert!(node.validate().is_ok(), "{}", node.validate().unwrap_err());

    let node = NativeNode {
        expr: NativeExpr::Binary {
            left: Box::new(window_on(input(), None, grid(0, 60_000, 4))),
            right: Box::new(window_on(input(), None, grid(30_000, 60_000, 4))),
            matching: add(),
        },
        output: evaluated(Arc::new([]), grid(0, 60_000, 4)),
    };
    let error = node.validate().unwrap_err();
    assert!(error.to_string().contains("different grids"), "{error}");
}

#[test]
fn a_binary_operation_broadcasts_a_scalar() {
    let shared = grid(0, 60_000, 4);
    let vector = window_on(input(), None, Arc::clone(&shared));
    let node = NativeNode {
        expr: NativeExpr::Binary {
            left: Box::new(vector),
            right: Box::new(scalar_on(1.0, Arc::clone(&shared))),
            matching: add(),
        },
        output: evaluated(Arc::new([]), Arc::clone(&shared)),
    };
    assert!(node.validate().is_ok());

    let node = NativeNode {
        expr: NativeExpr::Binary {
            left: Box::new(scalar_on(1.0, Arc::clone(&shared))),
            right: Box::new(window_on(input(), None, Arc::clone(&shared))),
            matching: add(),
        },
        output: evaluated(Arc::new([]), Arc::clone(&shared)),
    };
    assert!(node.validate().is_ok());
}

/// `time()`, `vector(1)` and a parameterized map's scalar parameter contribute no labels on either
/// side. Ownership is checked against an aliasing vector, so an implementation that always answered
/// `false` would fail.
#[test]
fn a_broadcast_side_contributes_no_labels() {
    let shared = grid(0, 60_000, 4);
    let source_tags = vec![vec!["host".to_string(), "zone".to_string()]];
    let vector = || window_on(input(), None, Arc::clone(&shared));
    let eval_time = || NativeNode {
        expr: NativeExpr::EvalTime { date: None },
        output: NativeType::Scalar(Arc::clone(&shared)),
    };
    let vector_of_one = || NativeNode {
        expr: NativeExpr::VectorOf {
            input: Box::new(scalar_on(1.0, Arc::clone(&shared))),
        },
        output: evaluated(fields(1), Arc::clone(&shared)),
    };
    let aliasing = || {
        map_over(rewritten(
            window_on(input(), None, Arc::clone(&shared)),
            "host",
            "host",
        ))
    };
    let clamp_max = |inner: NativeNode| {
        let output = inner.output.clone();
        NativeNode {
            expr: NativeExpr::ParameterizedMap {
                input: Box::new(inner),
                op: ParameterizedOp::ClampMax,
                parameters: vec![scalar_on(1.0, Arc::clone(&shared))],
            },
            output,
        }
    };
    let binary = |left: NativeNode, right: NativeNode| NativeNode {
        expr: NativeExpr::Binary {
            left: Box::new(left),
            right: Box::new(right),
            matching: add(),
        },
        output: vector().output,
    };
    let tags = |node: &NativeNode| fused_output_tags(node, &source_tags);
    let scan = vec!["host".to_string(), "zone".to_string()];

    // `rate(x[5m]) + time()` and `time() + rate(x[5m])`.
    assert_eq!(
        Some(scan.clone()),
        tags(&vector()),
        "the vector side reports the labels its scan carries"
    );
    assert_eq!(
        Some(scan.clone()),
        tags(&binary(vector(), eval_time())),
        "`time()` contributes no label"
    );
    assert_eq!(
        Some(scan.clone()),
        tags(&binary(eval_time(), vector())),
        "`time()` contributes no label with the vector on the right either"
    );

    assert_eq!(
        Some(Vec::new()),
        tags(&vector_of_one()),
        "`vector(1)` reports no label set of its own"
    );
    assert_eq!(
        Some(scan.clone()),
        tags(&binary(vector(), vector_of_one())),
        "`vector(1)` contributes no label with the vector on the left"
    );
    assert_eq!(
        Some(Vec::new()),
        tags(&binary(vector_of_one(), vector())),
        "`vector(1)` on the left is the match key, and it names no label"
    );

    // `clamp_max(rate(x[5m]), 1)`.
    assert_eq!(
        Some(scan.clone()),
        tags(&clamp_max(vector())),
        "a scalar parameter contributes no label"
    );
    assert_eq!(
        Some(scan.clone()),
        tags(&binary(clamp_max(vector()), eval_time())),
        "a broadcast over a parameterized map keeps the map's input labels"
    );
    assert_eq!(
        Some(scan.clone()),
        tags(&binary(eval_time(), clamp_max(vector()))),
        "the same with the constant written first"
    );

    assert!(
        duplicates_canonical_labels(&aliasing(), &source_tags, &[]),
        "the fixture aliases: a rewrite of a label its input carries can fold two series into one"
    );
    assert_eq!(
        duplicates_canonical_labels(&aliasing(), &source_tags, &[]),
        duplicates_canonical_labels(&clamp_max(aliasing()), &source_tags, &[]),
        "a scalar parameter carries no labels, so the map answers its input's identity"
    );
    for node in [
        binary(aliasing(), eval_time()),
        binary(eval_time(), aliasing()),
        binary(clamp_max(aliasing()), eval_time()),
        binary(eval_time(), clamp_max(aliasing())),
    ] {
        assert_eq!(
            duplicates_canonical_labels(&aliasing(), &source_tags, &[]),
            duplicates_canonical_labels(&node, &source_tags, &[]),
            "a broadcast keeps the series identity of its vector side"
        );
    }
    // With `vector(1)` the binary is a vector match, which files rows by result label set.
    for node in [
        binary(aliasing(), vector_of_one()),
        binary(vector_of_one(), aliasing()),
    ] {
        assert!(
            !duplicates_canonical_labels(&node, &source_tags, &[]),
            "a vector-vector match answers one series per label set, whatever aliases below it"
        );
    }
}

#[test]
fn a_scalar_broadcast_cannot_change_the_field_count() {
    let shared = grid(0, 60_000, 4);
    let node = NativeNode {
        expr: NativeExpr::Binary {
            left: Box::new(window_fields(input_with_fields(2), Arc::clone(&shared), 2)),
            right: Box::new(scalar_on(1.0, Arc::clone(&shared))),
            matching: add(),
        },
        output: evaluated(fields(1), shared),
    };
    let error = node.validate().unwrap_err();
    assert!(
        error
            .to_string()
            .contains("does not produce the vector side's fields"),
        "{error}"
    );
}

/// `vector_match::binary_output_schema` keeps `min(lhs, rhs)` fields.
#[test]
fn a_binary_operation_over_two_vectors_matches_the_shorter_side() {
    let shared = grid(0, 60_000, 4);
    let node = NativeNode {
        expr: NativeExpr::Binary {
            left: Box::new(window_fields(input_with_fields(2), Arc::clone(&shared), 2)),
            right: Box::new(window_fields(input_with_fields(1), Arc::clone(&shared), 1)),
            matching: add(),
        },
        output: evaluated(fields(2), Arc::clone(&shared)),
    };
    let error = node.validate().unwrap_err();
    assert!(
        error.to_string().contains(
            "a binary operation over two vectors declares 2 field(s) but its input provides 1"
        ),
        "{error}"
    );

    let node = NativeNode {
        expr: NativeExpr::Binary {
            left: Box::new(window_fields(input_with_fields(2), Arc::clone(&shared), 2)),
            right: Box::new(window_fields(input_with_fields(1), Arc::clone(&shared), 1)),
            matching: add(),
        },
        output: evaluated(fields(1), shared),
    };
    assert!(node.validate().is_ok(), "{}", node.validate().unwrap_err());
}

#[test]
fn two_scalars_cannot_produce_a_vector() {
    let shared = grid(0, 60_000, 4);
    let node = NativeNode {
        expr: NativeExpr::Binary {
            left: Box::new(scalar_on(1.0, Arc::clone(&shared))),
            right: Box::new(scalar_on(2.0, Arc::clone(&shared))),
            matching: add(),
        },
        output: evaluated(Arc::new([]), shared),
    };
    let error = node.validate().unwrap_err();
    assert!(
        error
            .to_string()
            .contains("two scalars do not produce a scalar"),
        "{error}"
    );
}

#[test]
fn vector_of_keeps_its_scalars_grid() {
    let shared = grid(0, 60_000, 4);
    let vector_of = |output: NativeType| NativeNode {
        expr: NativeExpr::VectorOf {
            input: Box::new(scalar_on(1.0, Arc::clone(&shared))),
        },
        output,
    };

    let same = vector_of(evaluated(fields(1), grid(0, 60_000, 4)));
    assert!(same.validate().is_ok(), "{}", same.validate().unwrap_err());

    let missing = vector_of(NativeType::Samples(Arc::new(SeriesSchema {
        fields: fields(1),
        eval_grid: None,
    })));
    let error = missing.validate().unwrap_err();
    assert!(
        error
            .to_string()
            .contains("vector() produces values without a grid"),
        "{error}"
    );

    let mismatched = vector_of(evaluated(fields(1), grid(0, 30_000, 8)));
    let error = mismatched.validate().unwrap_err();
    assert!(
        error
            .to_string()
            .contains("vector() declares a grid its output does not carry"),
        "{error}"
    );
}

#[test]
fn a_constant_operand_reads_one_series_at_a_time() {
    let shared = grid(0, 60_000, 4);
    let vector = || window_on(input(), None, Arc::clone(&shared));
    let binary = |left: NativeNode, right: NativeNode| NativeNode {
        expr: NativeExpr::Binary {
            left: Box::new(left),
            right: Box::new(right),
            matching: add(),
        },
        output: vector().output,
    };
    let aggregate = NativeNode {
        expr: NativeExpr::Aggregate {
            input: Box::new(vector()),
            op: BoundAggregate {
                kind: AggregateKind::Sum,
                group: Grouping::By(Arc::new(["job".into()])),
                stage: AggregateStage::Complete,
                field_kind: FieldKind::Float,
            },
        },
        output: evaluated(Arc::new([]), Arc::clone(&shared)),
    };

    // `100 - rate(v0[5m])`, and the same constant written on the other side.
    for node in [
        binary(scalar_on(100.0, Arc::clone(&shared)), vector()),
        binary(vector(), scalar_on(100.0, Arc::clone(&shared))),
    ] {
        assert!(
            !reads_across_series(&node),
            "a broadcast reaches each series the vector side answers: {node:?}"
        );
    }
    // `sum(rate(v0[5m])) + 100`.
    assert!(reads_across_series(&binary(
        aggregate,
        scalar_on(100.0, Arc::clone(&shared))
    )));
    // `scalar(rate(v0[5m]))`.
    let scalar_of = NativeNode {
        expr: NativeExpr::ScalarOf {
            input: Box::new(vector()),
        },
        output: NativeType::Scalar(Arc::clone(&shared)),
    };
    assert!(reads_across_series(&scalar_of));
    // `rate(v0[5m]) + rate(v0[5m])`.
    assert!(reads_across_series(&binary(vector(), vector())));
    // `1 + 2`.
    assert!(!reads_across_series(&binary(
        scalar_on(1.0, Arc::clone(&shared)),
        scalar_on(2.0, Arc::clone(&shared))
    )));
}

#[test]
fn a_binary_operation_cannot_consume_raw_samples() {
    let shared = grid(0, 60_000, 4);
    let vector = || window_on(input(), None, Arc::clone(&shared));

    let left_raw = NativeNode {
        expr: NativeExpr::Binary {
            left: Box::new(input()),
            right: Box::new(vector()),
            matching: add(),
        },
        output: evaluated(Arc::new([]), Arc::clone(&shared)),
    };
    let error = left_raw.validate().unwrap_err();
    assert!(
        error.to_string().contains("not raw samples on its left"),
        "{error}"
    );

    let right_raw = NativeNode {
        expr: NativeExpr::Binary {
            left: Box::new(vector()),
            right: Box::new(input()),
            matching: add(),
        },
        output: evaluated(Arc::new([]), shared),
    };
    let error = right_raw.validate().unwrap_err();
    assert!(
        error.to_string().contains("not raw samples on its right"),
        "{error}"
    );
}

#[test]
fn a_binary_operation_cannot_consume_state() {
    let shared = grid(0, 60_000, 4);
    let node = NativeNode {
        expr: NativeExpr::Binary {
            left: Box::new(window_on(input(), None, Arc::clone(&shared))),
            right: Box::new(partial_aggregate(window_on(
                input(),
                None,
                Arc::clone(&shared),
            ))),
            matching: add(),
        },
        output: evaluated(Arc::new([]), Arc::clone(&shared)),
    };
    let error = node.validate().unwrap_err();
    assert!(error.to_string().contains("aggregate state"), "{error}");
}

#[test]
fn a_complete_aggregate_cannot_change_the_field_count() {
    let out = grid(0, 60_000, 4);
    let node = NativeNode {
        expr: NativeExpr::Aggregate {
            input: Box::new(window_fields(input_with_fields(2), Arc::clone(&out), 2)),
            op: BoundAggregate {
                kind: AggregateKind::Sum,
                group: Grouping::By(Arc::new(["job".into()])),
                stage: AggregateStage::Complete,
                field_kind: FieldKind::Float,
            },
        },
        output: evaluated(fields(1), out),
    };
    let error = node.validate().unwrap_err();
    assert!(
        error
            .to_string()
            .contains("a complete aggregate declares 1 field(s) but its input provides 2"),
        "{error}"
    );
}

#[test]
fn an_aggregate_stage_must_agree_with_its_type() {
    let inner = window_over(input(), None);
    let value_grid = inner.output.grid().unwrap().clone();
    let node = NativeNode {
        expr: NativeExpr::Aggregate {
            input: Box::new(inner),
            op: BoundAggregate {
                kind: AggregateKind::Sum,
                group: Grouping::By(Arc::new(["job".into()])),
                stage: AggregateStage::Partial,
                field_kind: FieldKind::Float,
            },
        },
        output: evaluated(Arc::new([]), value_grid),
    };
    let error = node.validate().unwrap_err();
    assert!(
        error.to_string().contains("produces aggregate state"),
        "{error}"
    );
}

#[test]
fn a_partial_aggregate_cannot_change_the_accumulator_count() {
    let out = grid(0, 60_000, 4);
    let node = NativeNode {
        expr: NativeExpr::Aggregate {
            input: Box::new(window_fields(input_with_fields(2), Arc::clone(&out), 2)),
            op: BoundAggregate {
                kind: AggregateKind::Sum,
                group: Grouping::By(Arc::new(["job".into()])),
                stage: AggregateStage::Partial,
                field_kind: FieldKind::Float,
            },
        },
        output: NativeType::AggregateState(Arc::new(super::AggregateStateSchema {
            group: Grouping::By(Arc::new(["job".into()])),
            kind: datatypes::series::aggregate_state::AggregateStateKind::Sum,
            components: Arc::from([
                datatypes::series::aggregate_state::StateComponent::Value,
                datatypes::series::aggregate_state::StateComponent::Compensation,
            ]),
            accumulators: fields(1),
            grid: out,
        })),
    };
    let error = node.validate().unwrap_err();
    assert!(
        error
            .to_string()
            .contains("a partial aggregate declares 1 field(s) but its input provides 2"),
        "{error}"
    );
}

#[test]
fn a_partial_aggregate_groups_its_state_like_its_binding() {
    let mut node = partial_aggregate(window_over(input(), None));
    let NativeExpr::Aggregate { op, .. } = &mut node.expr else {
        unreachable!("a partial aggregate tree has an aggregate root")
    };
    op.group = Grouping::By(Arc::new(["instance".into()]));
    let error = node.validate().unwrap_err();
    assert!(
        error.to_string().contains("groups differ from the binding"),
        "{error}"
    );
}

#[test]
fn a_partial_aggregate_indexes_its_state_on_the_inputs_grid() {
    let node = NativeNode {
        expr: NativeExpr::Aggregate {
            input: Box::new(window_over(input(), None)),
            op: BoundAggregate {
                kind: AggregateKind::Sum,
                group: Grouping::By(Arc::new(["job".into()])),
                stage: AggregateStage::Partial,
                field_kind: FieldKind::Float,
            },
        },
        output: NativeType::AggregateState(Arc::new(super::AggregateStateSchema {
            group: Grouping::By(Arc::new(["job".into()])),
            kind: datatypes::series::aggregate_state::AggregateStateKind::Sum,
            components: Arc::from([
                datatypes::series::aggregate_state::StateComponent::Value,
                datatypes::series::aggregate_state::StateComponent::Compensation,
            ]),
            accumulators: Arc::new([]),
            grid: grid(0, 30_000, 8),
        })),
    };
    let error = node.validate().unwrap_err();
    assert!(
        error
            .to_string()
            .contains("indexed on a grid the input does not produce"),
        "{error}"
    );
}

#[test]
fn a_final_aggregate_groups_its_state_like_its_binding() {
    let mut node = final_aggregate(partial_aggregate(window_over(input(), None)));
    let NativeExpr::Aggregate { op, .. } = &mut node.expr else {
        unreachable!("a final aggregate tree has an aggregate root")
    };
    op.group = Grouping::By(Arc::new(["instance".into()]));
    let error = node.validate().unwrap_err();
    assert!(
        error.to_string().contains("groups differ from the binding"),
        "{error}"
    );
}

#[test]
fn a_grouping_cannot_swap_by_for_without() {
    let mut node = final_aggregate(partial_aggregate(window_over(input(), None)));
    let NativeExpr::Aggregate { op, .. } = &mut node.expr else {
        unreachable!("a final aggregate tree has an aggregate root")
    };
    op.group = Grouping::Without(Arc::new(["job".into()]));
    let error = node.validate().unwrap_err();
    assert!(
        error.to_string().contains("groups differ from the binding"),
        "{error}"
    );

    let mut node = final_aggregate(partial_aggregate(window_over(input(), None)));
    let NativeExpr::Aggregate { op, .. } = &mut node.expr else {
        unreachable!("a final aggregate tree has an aggregate root")
    };
    op.group = Grouping::By(Arc::new(["job".into()]));
    assert!(node.validate().is_ok());
}

#[test]
fn a_final_aggregate_cannot_change_the_field_count() {
    let out = grid(0, 60_000, 4);
    let state = NativeNode {
        expr: NativeExpr::Aggregate {
            input: Box::new(window_fields(input_with_fields(2), Arc::clone(&out), 2)),
            op: BoundAggregate {
                kind: AggregateKind::Sum,
                group: Grouping::By(Arc::new(["job".into()])),
                stage: AggregateStage::Partial,
                field_kind: FieldKind::Float,
            },
        },
        output: NativeType::AggregateState(Arc::new(super::AggregateStateSchema {
            group: Grouping::By(Arc::new(["job".into()])),
            kind: datatypes::series::aggregate_state::AggregateStateKind::Sum,
            components: Arc::from([
                datatypes::series::aggregate_state::StateComponent::Value,
                datatypes::series::aggregate_state::StateComponent::Compensation,
            ]),
            accumulators: fields(2),
            grid: Arc::clone(&out),
        })),
    };
    assert!(
        state.validate().is_ok(),
        "{}",
        state.validate().unwrap_err()
    );

    let node = NativeNode {
        expr: NativeExpr::Aggregate {
            input: Box::new(state),
            op: BoundAggregate {
                kind: AggregateKind::Sum,
                group: Grouping::By(Arc::new(["job".into()])),
                stage: AggregateStage::Final,
                field_kind: FieldKind::Float,
            },
        },
        output: evaluated(fields(1), out),
    };
    let error = node.validate().unwrap_err();
    assert!(
        error
            .to_string()
            .contains("a final aggregate declares 1 field(s) but its input provides 2"),
        "{error}"
    );
}

#[test]
fn a_final_aggregate_cannot_consume_a_window() {
    let inner = window_over(input(), None);
    let value_grid = inner.output.grid().unwrap().clone();
    let node = NativeNode {
        expr: NativeExpr::Aggregate {
            input: Box::new(inner),
            op: BoundAggregate {
                kind: AggregateKind::Sum,
                group: Grouping::By(Arc::new(["job".into()])),
                stage: AggregateStage::Final,
                field_kind: FieldKind::Float,
            },
        },
        output: evaluated(Arc::new([]), value_grid),
    };
    let error = node.validate().unwrap_err();
    assert!(
        error.to_string().contains("consumes aggregate state"),
        "{error}"
    );
}

#[test]
fn a_complete_aggregate_cannot_consume_state() {
    let state = partial_aggregate(window_over(input(), None));
    let state_grid = state_grid(&state);
    let node = NativeNode {
        expr: NativeExpr::Aggregate {
            input: Box::new(state),
            op: BoundAggregate {
                kind: AggregateKind::Sum,
                group: Grouping::By(Arc::new(["job".into()])),
                stage: AggregateStage::Complete,
                field_kind: FieldKind::Float,
            },
        },
        output: evaluated(Arc::new([]), state_grid),
    };
    let error = node.validate().unwrap_err();
    assert!(
        error.to_string().contains("consumes an evaluated vector"),
        "{error}"
    );
}

#[test]
fn a_scalar_node_must_produce_a_scalar() {
    let node = NativeNode {
        expr: NativeExpr::Scalar(BoundScalar { value: 1.0 }),
        output: evaluated(Arc::new([]), grid(0, 60_000, 4)),
    };
    let error = node.validate().unwrap_err();
    assert!(
        error.to_string().contains("does not produce a scalar"),
        "{error}"
    );
}

#[test]
fn an_input_must_report_the_binding_it_was_bound_to() {
    let node = NativeNode {
        expr: NativeExpr::Input(BoundInput {
            output: NativeType::Samples(Arc::new(SeriesSchema {
                fields: fields(1),
                eval_grid: None,
            })),
            source_index: 0,
            ordering: SeriesOrdering::KeyThenTime,
            time_unit: Default::default(),
        }),
        output: raw(),
    };
    let error = node.validate().unwrap_err();
    assert!(error.to_string().contains("not the binding"), "{error}");
}

#[test]
fn an_input_can_bind_aggregate_state() {
    let state = partial_aggregate(window_over(input(), None));
    let bound = NativeNode {
        expr: NativeExpr::Input(BoundInput {
            output: state.output.clone(),
            source_index: 0,
            ordering: SeriesOrdering::Contiguous,
            time_unit: Default::default(),
        }),
        output: state.output.clone(),
    };
    assert!(bound.validate().is_ok());

    assert!(final_aggregate(bound).validate().is_ok());

    // Equivalent independent allocations are accepted; field, order, grid, and group changes remain invalid.
    let evaluated_a = evaluated(fields(2), grid(0, 60_000, 4));
    let equivalent = NativeNode {
        expr: NativeExpr::Input(BoundInput {
            output: evaluated_a.clone(),
            source_index: 0,
            ordering: SeriesOrdering::Contiguous,
            time_unit: Default::default(),
        }),
        output: evaluated(fields(2), grid(0, 60_000, 4)),
    };
    assert!(equivalent.validate().is_ok());

    let mismatches = [
        evaluated(fields(1), grid(0, 60_000, 4)),
        evaluated(
            Arc::from([
                FieldSpec {
                    name: Arc::from("f1"),
                },
                FieldSpec {
                    name: Arc::from("f0"),
                },
            ]),
            grid(0, 60_000, 4),
        ),
        evaluated(fields(2), grid(60_000, 60_000, 4)),
    ];
    for output in mismatches {
        let mismatch = NativeNode {
            expr: NativeExpr::Input(BoundInput {
                output: evaluated_a.clone(),
                source_index: 0,
                ordering: SeriesOrdering::Contiguous,
                time_unit: Default::default(),
            }),
            output,
        };
        assert!(mismatch.validate().is_err());
    }

    let state_a = partial_aggregate(window_over(input(), None)).output;
    let NativeType::AggregateState(schema_a) = &state_a else {
        unreachable!()
    };
    let state_group_mismatch = NativeType::AggregateState(Arc::new(super::AggregateStateSchema {
        group: Grouping::Without(Arc::new([Arc::from("job")])),
        accumulators: schema_a.accumulators.clone(),
        kind: schema_a.kind,
        components: schema_a.components.clone(),
        grid: schema_a.grid.clone(),
    }));
    let mismatch = NativeNode {
        expr: NativeExpr::Input(BoundInput {
            output: state_a,
            source_index: 0,
            ordering: SeriesOrdering::Contiguous,
            time_unit: Default::default(),
        }),
        output: state_group_mismatch,
    };
    assert!(mismatch.validate().is_err());

    let state_grid = grid(0, 60_000, 4);
    let state = NativeType::AggregateState(Arc::new(super::AggregateStateSchema {
        group: Grouping::By(Arc::new([Arc::from("job")])),
        accumulators: fields(2),
        kind: AggregateStateKind::Sum,
        components: Arc::from([StateComponent::Value, StateComponent::Compensation]),
        grid: Arc::clone(&state_grid),
    }));
    let equivalent_state = NativeType::AggregateState(Arc::new(super::AggregateStateSchema {
        group: Grouping::By(Arc::new([Arc::from("job")])),
        accumulators: fields(2),
        kind: AggregateStateKind::Sum,
        components: Arc::from([StateComponent::Value, StateComponent::Compensation]),
        grid: Arc::clone(&state_grid),
    }));
    let state_input = |bound: NativeType, output: NativeType| NativeNode {
        expr: NativeExpr::Input(BoundInput {
            output: bound,
            source_index: 0,
            ordering: SeriesOrdering::Contiguous,
            time_unit: Default::default(),
        }),
        output,
    };
    assert!(
        state_input(state.clone(), equivalent_state)
            .validate()
            .is_ok()
    );
    let reversed_accumulators = NativeType::AggregateState(Arc::new(super::AggregateStateSchema {
        group: Grouping::By(Arc::new([Arc::from("job")])),
        kind: AggregateStateKind::Sum,
        components: Arc::from([StateComponent::Value, StateComponent::Compensation]),
        accumulators: Arc::from([
            FieldSpec {
                name: Arc::from("f1"),
            },
            FieldSpec {
                name: Arc::from("f0"),
            },
        ]),
        grid: state_grid,
    }));
    assert!(
        state_input(state.clone(), reversed_accumulators)
            .validate()
            .is_err()
    );
}

#[test]
fn a_vector_operation_cannot_consume_raw_samples() {
    let node = NativeNode {
        expr: NativeExpr::Vector {
            input: Box::new(input()),
            op: BoundVectorOp::LimitRatio { ratio: 0.5 },
        },
        output: evaluated(Arc::new([]), grid(0, 60_000, 4)),
    };
    let error = node.validate().unwrap_err();
    assert!(error.to_string().contains("an evaluated vector"), "{error}");
}

/// Built directly, because every public constructor declines this node.
#[test]
fn a_scalar_root_claiming_samples_is_refused() {
    let statement_grid = grid(0, 60_000, 4);
    let tree = NativeTree {
        root: NativeNode {
            expr: NativeExpr::Scalar(BoundScalar { value: 1.0 }),
            output: evaluated(Arc::new([]), Arc::clone(&statement_grid)),
        },
    };
    let binding = FusedSeriesBinding {
        grid: statement_grid,
        time_index: "time".to_string(),
        tags: vec![],
        metric_name: None,
    };

    let error = FusedSeries::try_new(
        Arc::from("1"),
        tree,
        binding,
        Vec::new(),
        Arc::new(DFSchema::empty()),
    )
    .expect_err("a samples root reads no source while reporting samples");

    assert!(
        error.to_string().contains("does not produce a scalar"),
        "the refusal must name the contract the root breaks: {error}"
    );
}

#[test]
fn a_samples_root_without_an_input_is_refused() {
    let tree = NativeTree::try_new(input()).unwrap();
    let binding = FusedSeriesBinding {
        grid: grid(0, 60_000, 4),
        time_index: "time".to_string(),
        tags: vec![],
        metric_name: None,
    };
    let error = FusedSeries::try_new(
        Arc::from("some_metric"),
        tree,
        binding,
        Vec::new(),
        Arc::new(DFSchema::empty()),
    )
    .expect_err("a samples root without an input is refused");
    assert!(error.to_string().contains("source indexes"), "{error}");
}

#[test]
fn info_reads_the_sample_times_of_one_field() {
    let out = grid(0, 60_000, 4);
    let info_of = |value: InstantValue, fields: usize| NativeNode {
        expr: NativeExpr::Info {
            base: Box::new(window_fields(input_with_fields(1), Arc::clone(&out), 1)),
            info: Box::new(NativeNode {
                expr: NativeExpr::Instant {
                    input: Box::new(input_with_fields(fields)),
                    op: BoundInstant {
                        lookback_ms: 300_000,
                        offset_ms: 0,
                        at_ms: None,
                        value,
                        output_grid: Arc::clone(&out),
                    },
                },
                output: evaluated(self::fields(fields), Arc::clone(&out)),
            }),
            selector: InfoSelector {
                name_matchers: Vec::new(),
                data_labels: Vec::new(),
                keep_unmatched: true,
            },
        },
        output: evaluated(self::fields(1), Arc::clone(&out)),
    };
    info_of(InstantValue::InfoTimestamp, 1).validate().unwrap();
    for (value, fields, expected) in [
        (InstantValue::Sample, 1, "not their values"),
        (InstantValue::InfoTimestamp, 2, "carry 2 fields"),
    ] {
        let error = info_of(value, fields).validate().unwrap_err();
        assert!(error.to_string().contains(expected), "{error}");
    }
}

/// `label_replace(x, dst, "$1", src, "(.*)")` over `inner`, a rewrite that writes `dst`.
fn rewritten(inner: NativeNode, dst: &str, src: &str) -> NativeNode {
    replaced(inner, dst, "$1", src)
}

/// `label_replace(x, dst, replacement, src, "(.*)")` over `inner`.
fn replaced(inner: NativeNode, dst: &str, replacement: &str, src: &str) -> NativeNode {
    let output = inner.output.clone();
    NativeNode {
        expr: NativeExpr::Map {
            input: Box::new(inner),
            op: BoundMap {
                ops: Arc::new([MapOp::Label(Arc::new(
                    crate::map_label::LabelRewrite::replace(dst, replacement, src, "(.*)")
                        .expect("the rewrite compiles"),
                ))]),
            },
        },
        output,
    }
}

/// `Merge(inner)`: the canonical collection over `inner`.
fn merge_over(inner: NativeNode) -> NativeNode {
    let output = inner.output.clone();
    NativeNode {
        expr: NativeExpr::Merge {
            input: Box::new(inner),
        },
        output,
    }
}

/// The labels the fixture scan reports: one tag, which is what its series are told apart by.
fn scan_tags() -> Vec<Vec<String>> {
    vec![vec!["host".to_string()]]
}

/// The labels a scan bound to one metric reports: its tag, and the name its binding gives every
/// series it hands over, which is not one of its tag columns.
fn named_scan_tags() -> Vec<Vec<String>> {
    vec![vec!["host".to_string(), "__name__".to_string()]]
}

#[test]
fn a_fresh_destination_does_not_alias() {
    let out = grid(0, 60_000, 4);
    let inner = keeping_window_fields(input_with_fields(1), Arc::clone(&out), 1);
    assert!(!duplicates_canonical_labels(
        &rewritten(inner, "dst", "host"),
        &scan_tags(),
        &[]
    ));
}

#[test]
fn a_rewrite_of_an_existing_label_aliases() {
    let out = grid(0, 60_000, 4);
    let inner = window_fields(input_with_fields(1), Arc::clone(&out), 1);
    assert!(duplicates_canonical_labels(
        &rewritten(inner, "host", "host"),
        &scan_tags(),
        &[]
    ));
}

/// `__name__` is a runtime label of a named scan even though it is not a tag column.
#[test]
fn a_rewrite_of_the_metric_name_aliases_a_named_source() {
    let out = grid(0, 60_000, 4);
    let inner = input_on(Arc::clone(&out));
    let named = vec![vec!["host".to_string(), "__name__".to_string()]];
    assert!(duplicates_canonical_labels(
        &rewritten(inner, "__name__", "__name__"),
        &named,
        &[]
    ));
    let inner = input_on(Arc::clone(&out));
    assert!(duplicates_canonical_labels(
        &replaced(inner, "__name__", "", "__name__"),
        &named,
        &[]
    ));
}

/// The scan below a name-dropping kernel may still hold several metrics whose ordinary labels are
/// equal.
#[test]
fn a_name_rewrite_above_a_dropped_name_is_collected() {
    let out = grid(0, 60_000, 4);
    let named = vec![vec!["host".to_string(), "__name__".to_string()]];
    let selected = || input_on(Arc::clone(&out));
    let timestamp = |inner: NativeNode| NativeNode {
        expr: NativeExpr::Timestamp {
            input: Box::new(inner),
        },
        output: evaluated(fields(1), Arc::clone(&out)),
    };
    for (name, dropped) in [
        ("abs", map_over(selected())),
        ("timestamp", timestamp(selected())),
        (
            "rate",
            window_fields(input_with_fields(1), Arc::clone(&out), 1),
        ),
    ] {
        assert!(
            duplicates_canonical_labels(
                &replaced(dropped, "__name__", "same", "missing"),
                &named,
                &[]
            ),
            "{name}: a name write may alias metrics the kernel left indistinguishable"
        );
    }
    // Over a name-keeping kernel the rewrite alone decides the answer.
    let keeping = keeping_window_fields(input_with_fields(1), Arc::clone(&out), 1);
    assert!(
        !duplicates_canonical_labels(&rewritten(keeping, "dst", "host"), &named, &[]),
        "a fresh ordinary destination cannot alias"
    );
}

#[test]
fn a_written_name_survives_only_where_the_tree_keeps_it() {
    let out = grid(0, 60_000, 4);
    let selected = || input_on(Arc::clone(&out));
    let runtime = vec![vec!["host".to_string(), "__name__".to_string()]];
    let columns = vec![vec!["host".to_string()]];
    let written = || rewritten(selected(), "__name__", "__name__");
    let name_kept = |tags: Option<Vec<String>>| {
        tags.is_some_and(|tags| tags.iter().any(|tag| tag == "__name__"))
    };

    assert_eq!(
        Some(vec!["host".to_string(), "__name__".to_string()]),
        fused_output_tags(&written(), &runtime)
    );
    assert_eq!(
        Some(vec!["host".to_string(), "__name__".to_string()]),
        fused_output_tags(&written(), &columns)
    );
    assert_eq!(
        Some(vec!["host".to_string()]),
        fused_output_tags(&replaced(selected(), "__name__", "", "__name__"), &columns)
    );
    // Whether a delete-only rewrite removes the name depends on the regex, so the label stays.
    assert_eq!(
        Some(vec!["host".to_string(), "__name__".to_string()]),
        fused_output_tags(&replaced(selected(), "__name__", "", "__name__"), &runtime)
    );

    let histogram = |inner: NativeNode| NativeNode {
        expr: NativeExpr::Map {
            input: Box::new(inner),
            op: BoundMap {
                ops: Arc::new([MapOp::Histogram(NativeHistogramFunction::Count)]),
            },
        },
        output: evaluated(fields(1), Arc::clone(&out)),
    };
    let timestamp = |inner: NativeNode| NativeNode {
        expr: NativeExpr::Timestamp {
            input: Box::new(inner),
        },
        output: evaluated(fields(1), Arc::clone(&out)),
    };
    for (name, dropped) in [
        ("abs", map_over(written())),
        ("histogram_count", histogram(written())),
        ("timestamp", timestamp(written())),
        ("rate", window_fields(written(), Arc::clone(&out), 1)),
    ] {
        assert!(!name_kept(fused_output_tags(&dropped, &runtime)), "{name}");
        assert!(!name_kept(fused_output_tags(&dropped, &columns)), "{name}");
    }
}

/// `result_metric` drops the name before it copies include labels, so `group_left(__name__)` takes
/// the one side's name.
#[test]
fn an_included_metric_name_survives_an_arithmetic_match() {
    let out = grid(0, 60_000, 4);
    let input = |source_index: usize| {
        let output = NativeType::Samples(Arc::new(SeriesSchema {
            fields: fields(1),
            eval_grid: None,
        }));
        NativeNode {
            expr: NativeExpr::Input(BoundInput {
                output: output.clone(),
                source_index,
                ordering: SeriesOrdering::KeyThenTime,
                time_unit: Default::default(),
            }),
            output,
        }
    };
    let binary = |left: NativeNode, right: NativeNode, matching: BinaryMatching| NativeNode {
        expr: NativeExpr::Binary {
            left: Box::new(left),
            right: Box::new(right),
            matching,
        },
        output: evaluated(fields(1), Arc::clone(&out)),
    };
    let group_left = || BinaryMatching {
        op: BinaryOp::Mul,
        return_bool: false,
        labels: MatchingLabels::On(vec![Arc::from("host")]),
        cardinality: Cardinality::ManyToOne(vec![Arc::from("__name__")]),
        fill: FillValues::default(),
    };
    let source_tags = vec![
        vec!["host".to_string(), "__name__".to_string()],
        vec!["host".to_string(), "__name__".to_string()],
    ];
    let tagged = |source_index: usize| input(source_index);

    let renamed = replaced(tagged(1), "__name__", "renamed", "__name__");
    assert_eq!(
        Some(vec!["host".to_string(), "__name__".to_string()]),
        fused_output_tags(&binary(tagged(0), renamed, group_left()), &source_tags)
    );
    let unnamed_tags = vec![
        vec!["host".to_string(), "__name__".to_string()],
        vec!["host".to_string()],
    ];
    assert_eq!(
        Some(vec!["host".to_string()]),
        fused_output_tags(&binary(tagged(0), tagged(1), group_left()), &unnamed_tags)
    );
    let group_right = || BinaryMatching {
        op: BinaryOp::Mul,
        return_bool: false,
        labels: MatchingLabels::On(vec![Arc::from("host")]),
        cardinality: Cardinality::OneToMany(vec![Arc::from("__name__")]),
        fill: FillValues::default(),
    };
    let renamed = replaced(tagged(0), "__name__", "renamed", "__name__");
    assert_eq!(
        Some(vec!["host".to_string(), "__name__".to_string()]),
        fused_output_tags(&binary(renamed, tagged(1), group_right()), &source_tags)
    );
    let bool_comparison = || BinaryMatching {
        op: BinaryOp::Eq,
        return_bool: true,
        labels: MatchingLabels::On(vec![Arc::from("host")]),
        cardinality: Cardinality::ManyToOne(vec![Arc::from("__name__")]),
        fill: FillValues::default(),
    };
    let renamed = replaced(tagged(1), "__name__", "renamed", "__name__");
    assert_eq!(
        Some(vec!["host".to_string(), "__name__".to_string()]),
        fused_output_tags(&binary(tagged(0), renamed, bool_comparison()), &source_tags)
    );

    // `result_metric` removes an include label the one side lacks, the base name included.
    let filtering = || BinaryMatching {
        op: BinaryOp::Eq,
        return_bool: false,
        labels: MatchingLabels::On(vec![Arc::from("host")]),
        cardinality: Cardinality::ManyToOne(vec![Arc::from("__name__")]),
        fill: FillValues::default(),
    };
    assert_eq!(
        Some(vec!["host".to_string()]),
        fused_output_tags(&binary(tagged(0), tagged(1), filtering()), &unnamed_tags)
    );
}

#[test]
fn an_unknown_source_may_alias() {
    let out = grid(0, 60_000, 4);
    let inner = window_fields(input_with_fields(1), Arc::clone(&out), 1);
    assert!(duplicates_canonical_labels(
        &rewritten(inner, "dst", "host"),
        &[],
        &[]
    ));
}

/// A name drop is proved only over a single-metric source without `__type__`/`__unit__` tags. The
/// `NULL`/`''` key pair is deliberately outside the proof.
#[test]
fn dropping_the_metric_name_is_a_new_source() {
    let out = grid(0, 60_000, 4);
    let single = [Some(Arc::<str>::from("some_metric"))];
    let dropped = window_fields(input_with_fields(1), Arc::clone(&out), 1);
    assert!(duplicates_canonical_labels(
        &dropped,
        &named_scan_tags(),
        &[]
    ));
    assert!(!duplicates_canonical_labels(
        &dropped,
        &named_scan_tags(),
        &single
    ));
    assert!(duplicates_canonical_labels(
        &dropped,
        &named_scan_tags(),
        &[None]
    ));
    for metadata in ["__type__", "__unit__"] {
        let mut tags = named_scan_tags();
        tags[0].push(metadata.to_string());
        assert!(
            duplicates_canonical_labels(&dropped, &tags, &single),
            "{metadata}"
        );
    }
    assert!(!duplicates_canonical_labels(
        &map_over(input_on(Arc::clone(&out))),
        &named_scan_tags(),
        &single
    ));
    let keeping = keeping_window_fields(input_with_fields(1), Arc::clone(&out), 1);
    assert!(!duplicates_canonical_labels(
        &keeping,
        &named_scan_tags(),
        &[]
    ));
    let stamps = |inner: NativeNode| NativeNode {
        expr: NativeExpr::Timestamp {
            input: Box::new(inner),
        },
        output: evaluated(fields(1), Arc::clone(&out)),
    };
    assert!(duplicates_canonical_labels(
        &stamps(input_on(Arc::clone(&out))),
        &named_scan_tags(),
        &[]
    ));
    assert!(duplicates_canonical_labels(
        &stamps(input_on(Arc::clone(&out))),
        &named_scan_tags(),
        &[None]
    ));
    assert!(!duplicates_canonical_labels(
        &stamps(input_on(Arc::clone(&out))),
        &named_scan_tags(),
        &single
    ));
    assert!(!duplicates_canonical_labels(
        &instant_sample(input_on(Arc::clone(&out)), Arc::clone(&out)),
        &named_scan_tags(),
        &[]
    ));
}

/// Counted when the labels prove the drop, no merge sits below it, and `keys_survive` is `false`.
#[test]
fn a_drop_the_labels_prove_is_counted_only_when_its_keys_do_not() {
    let out = grid(0, 60_000, 4);
    let single = [Some(Arc::<str>::from("some_metric"))];
    let named = named_scan_tags();
    // `rate(x[5m])` and `abs(abs(x))` over one metric.
    for keys in [false, true] {
        let counted = !keys;
        assert_eq!(
            counted,
            leaves_a_drop_to_the_storage_keys(
                &NativeTree::try_new(window_fields(input_with_fields(1), Arc::clone(&out), 1))
                    .unwrap(),
                &named,
                &single,
                keys,
            ),
            "`rate(x[5m])` with keys_survive = {keys}"
        );
        assert_eq!(
            counted,
            leaves_a_drop_to_the_storage_keys(
                &NativeTree::try_new(map_over(map_over(input_on(Arc::clone(&out))))).unwrap(),
                &named,
                &single,
                keys,
            ),
            "`abs(abs(x))` with keys_survive = {keys}"
        );
    }
    assert!(!leaves_a_drop_to_the_storage_keys(
        &NativeTree::try_new(window_fields(input_with_fields(1), Arc::clone(&out), 1)).unwrap(),
        &named,
        &[None],
        false,
    ));
    assert!(!leaves_a_drop_to_the_storage_keys(
        &NativeTree::try_new(keeping_window_fields(
            input_with_fields(1),
            Arc::clone(&out),
            1
        ))
        .unwrap(),
        &named,
        &single,
        false,
    ));
    assert!(!leaves_a_drop_to_the_storage_keys(
        &NativeTree::try_new(window_on(
            merge_over(input_on(Arc::clone(&out))),
            Some(Arc::clone(&out)),
            Arc::clone(&out),
        ))
        .unwrap(),
        &named,
        &single,
        false,
    ));
}

#[test]
fn isolated_candidate_ranking_accepts_bottomk_grouping_and_fractional_or_sub_unit_k() {
    let out = grid(0, 60_000, 4);
    let candidate = |k, top, group| NativeNode {
        expr: NativeExpr::Vector {
            input: Box::new(instant_sample(input_with_fields(1), Arc::clone(&out))),
            op: BoundVectorOp::TopK { k, top, group },
        },
        output: evaluated(fields(1), Arc::clone(&out)),
    };
    let ungrouped = || -> Grouping { Grouping::By(Arc::new([])) };
    for (name, k, top, group) in [
        ("topk(1)", 1.0, true, ungrouped()),
        ("bottomk(1)", 1.0, false, ungrouped()),
        (
            "topk(1) by host",
            1.0,
            true,
            Grouping::By(Arc::new(["host".into()])),
        ),
        (
            "topk(1) without host",
            1.0,
            true,
            Grouping::Without(Arc::new(["host".into()])),
        ),
        ("topk(1.5)", 1.5, true, ungrouped()),
        ("topk(0.5)", 0.5, true, ungrouped()),
    ] {
        let node = candidate(k, top, group);
        assert!(isolated_candidate_ranking(&node), "{name}");
        assert!(node.validate().is_ok(), "{name}");
    }
    for (name, k) in [
        ("NaN", f64::NAN),
        ("+Inf", f64::INFINITY),
        ("-Inf", f64::NEG_INFINITY),
        ("2^63", 9_223_372_036_854_774_784.0),
    ] {
        assert!(
            !isolated_candidate_ranking(&candidate(k, true, ungrouped())),
            "{name}"
        );
    }
}

/// Grouped `topk(1)` and an aggregate can each produce more than one series, which a rewrite above
/// them can alias.
#[test]
fn a_rewrite_after_ranking_or_grouping_may_alias() {
    let out = grid(0, 60_000, 4);
    let selected = || keeping_window_fields(input_with_fields(1), Arc::clone(&out), 1);
    let vector = |op| NativeNode {
        expr: NativeExpr::Vector {
            input: Box::new(selected()),
            op,
        },
        output: evaluated(fields(1), Arc::clone(&out)),
    };
    let group = || Grouping::By(Arc::new([Arc::from("host")]));
    let grouped_sum = NativeNode {
        expr: NativeExpr::Aggregate {
            input: Box::new(selected()),
            op: BoundAggregate {
                kind: AggregateKind::Sum,
                group: group(),
                stage: AggregateStage::Complete,
                field_kind: FieldKind::Float,
            },
        },
        output: evaluated(fields(1), Arc::clone(&out)),
    };
    let source_tags = vec![vec!["host".to_string(), "zone".to_string()]];
    for (name, inner) in [
        (
            "topk(2)",
            vector(BoundVectorOp::TopK {
                k: 2.0,
                top: true,
                group: Grouping::By(Arc::new([])),
            }),
        ),
        (
            "topk(1) by host",
            vector(BoundVectorOp::TopK {
                k: 1.0,
                top: true,
                group: group(),
            }),
        ),
        ("sum by host", grouped_sum),
    ] {
        assert!(
            !duplicates_canonical_labels(&inner, &source_tags, &[]),
            "{name}"
        );
        let output = inner.output.clone();
        let renamed = NativeNode {
            expr: NativeExpr::Map {
                input: Box::new(inner),
                op: BoundMap {
                    ops: Arc::new([MapOp::Label(Arc::new(
                        crate::map_label::LabelRewrite::replace("host", "same", "host", ".*")
                            .unwrap(),
                    ))]),
                },
            },
            output,
        };
        assert!(renamed.validate().is_ok(), "{name}");
        assert!(
            duplicates_canonical_labels(&renamed, &source_tags, &[]),
            "{name}"
        );
    }
}

#[test]
fn count_values_reports_its_grouping_and_the_label_it_writes() {
    let out = grid(0, 60_000, 4);
    let counted = |label: &str, group: Grouping| NativeNode {
        expr: NativeExpr::Vector {
            input: Box::new(window_fields(input_with_fields(1), Arc::clone(&out), 1)),
            op: BoundVectorOp::CountValues {
                label: Arc::from(label),
                group,
            },
        },
        output: evaluated(fields(1), Arc::clone(&out)),
    };
    let source_tags = vec![vec!["host".to_string(), "zone".to_string()]];
    let tags = |names: &[&str]| {
        Some(
            names
                .iter()
                .map(|name| name.to_string())
                .collect::<Vec<_>>(),
        )
    };

    assert_eq!(
        tags(&["zone", "value"]),
        fused_output_tags(
            &counted("value", Grouping::By(Arc::new([Arc::from("zone")]))),
            &source_tags
        )
    );
    assert_eq!(
        tags(&["zone", "value"]),
        fused_output_tags(
            &counted("value", Grouping::Without(Arc::new([Arc::from("host")]))),
            &source_tags
        )
    );
    assert_eq!(
        tags(&["zone"]),
        fused_output_tags(
            &counted("host", Grouping::Without(Arc::new([Arc::from("host")]))),
            &source_tags
        )
    );
    assert_eq!(
        tags(&["__name__"]),
        fused_output_tags(
            &counted("__name__", Grouping::By(Arc::new([]))),
            &source_tags
        )
    );
    assert_eq!(
        None,
        fused_output_tags(&counted("", Grouping::By(Arc::new([]))), &source_tags)
    );
}

/// The planner reports what the kernel's Prometheus v0.317 `generateGroupingLabels` answers:
/// `without` drops `__type__` and `__unit__` with the name, for an aggregate and `count_values`
/// alike; `by` keeps the ones it names.
#[test]
fn a_without_grouping_reports_no_metadata_labels() {
    let out = grid(0, 60_000, 4);
    let source_tags = vec![
        ["instance", "job", "__type__", "__unit__", "__name__"]
            .map(String::from)
            .to_vec(),
    ];
    let input = || Box::new(evaluated_field_input(0, Arc::clone(&out)));
    let aggregate = |group| NativeNode {
        expr: NativeExpr::Aggregate {
            input: input(),
            op: BoundAggregate {
                kind: AggregateKind::Sum,
                group,
                stage: AggregateStage::Complete,
                field_kind: FieldKind::Float,
            },
        },
        output: evaluated(fields(1), Arc::clone(&out)),
    };
    let count_values = |group| NativeNode {
        expr: NativeExpr::Vector {
            input: input(),
            op: BoundVectorOp::CountValues {
                label: Arc::from("value"),
                group,
            },
        },
        output: evaluated(fields(1), Arc::clone(&out)),
    };
    let without_instance = || Grouping::Without(Arc::new([Arc::from("instance")]));
    let tags = |names: &[&str]| Some(names.iter().map(|name| name.to_string()).collect());

    assert_eq!(
        tags(&["job"]),
        fused_output_tags(&aggregate(without_instance()), &source_tags)
    );
    assert_eq!(
        tags(&["__type__"]),
        fused_output_tags(
            &aggregate(Grouping::By(Arc::new([Arc::from("__type__")]))),
            &source_tags
        )
    );
    assert_eq!(
        tags(&["job", "value"]),
        fused_output_tags(&count_values(without_instance()), &source_tags)
    );
}

#[test]
fn a_merge_answers_one_series_per_set() {
    let out = grid(0, 60_000, 4);
    let aliasing = rewritten(
        window_fields(input_with_fields(1), Arc::clone(&out), 1),
        "host",
        "host",
    );
    assert!(!duplicates_canonical_labels(
        &merge_over(aliasing),
        &scan_tags(),
        &[]
    ));
}

/// A name-keeping window answers `Some(true)` unless its child is a boundary; a name-dropping window
/// answers whether the labels prove the drop.
#[test]
fn a_window_unifies_its_own_contributions() {
    let out = grid(0, 60_000, 4);
    let window_of = |inner: NativeNode, function: RangeFunction| NativeNode {
        expr: NativeExpr::Window {
            input: Box::new(inner),
            op: BoundWindow {
                function,
                window: RangeWindow {
                    range_ms: 300_000,
                    offset_ms: 0,
                    anchor_ms: None,
                    modifier: None,
                },
                input_grid: Some(Arc::clone(&out)),
                output_grid: Arc::clone(&out),
            },
        },
        output: evaluated(Arc::new([]), Arc::clone(&out)),
    };
    let boundary = || input_on(Arc::clone(&out));
    let collected = || merge_over(input_on(Arc::clone(&out)));
    let fragments = || map_over(input_on(Arc::clone(&out)));

    for (name, child, child_answer, window_answer) in [
        (
            "an already-unified child",
            collected(),
            Some(true),
            Some(true),
        ),
        (
            "fragments the window collects",
            fragments(),
            Some(false),
            Some(true),
        ),
        ("a boundary", boundary(), None, Some(false)),
    ] {
        assert_eq!(
            child_answer,
            unifies_its_own_contributions(&child, &[], &[]),
            "{name}: the child's own answer"
        );
        assert_eq!(
            window_answer,
            unifies_its_own_contributions(&window_of(child, RangeFunction::LastOverTime), &[], &[]),
            "{name}: a name-keeping window unifies whatever its child reported, and only a \
             boundary leaves it aliasing"
        );
    }
    // Without source facts a name-dropping window has no proof, whatever its child said.
    for child in [collected(), fragments()] {
        assert_eq!(
            Some(false),
            unifies_its_own_contributions(&window_of(child, RangeFunction::Rate), &[], &[]),
            "a name-dropping window over an unproved source may alias"
        );
    }
    assert_eq!(
        Some(false),
        unifies_its_own_contributions(&window_of(boundary(), RangeFunction::Rate), &[], &[]),
        "a boundary leaves the window's own answer aliasing"
    );
    let named = [vec!["host".to_string(), "__name__".to_string()]];
    let single = [Some(Arc::<str>::from("some_metric"))];
    let dropped = map_over(input_on(Arc::clone(&out)));
    assert_eq!(
        Some(true),
        unifies_its_own_contributions(
            &window_of(dropped.clone(), RangeFunction::Rate),
            &named,
            &single
        ),
        "a single metric's dropped name tells none of its series apart"
    );
    assert_eq!(
        Some(false),
        unifies_its_own_contributions(
            &window_of(dropped.clone(), RangeFunction::Rate),
            &named,
            &[None]
        ),
        "a source that may hand over several metrics is not proved"
    );
    let mut typed = named.clone();
    typed[0].push("__type__".to_string());
    assert_eq!(
        Some(false),
        unifies_its_own_contributions(
            &window_of(input_on(Arc::clone(&out)), RangeFunction::Rate),
            &typed,
            &single
        ),
        "a metadata tag the window drops is not proved constant"
    );
    // The map below already dropped `__type__`, so the window's own drop is proved.
    assert_eq!(
        Some(true),
        unifies_its_own_contributions(&window_of(dropped, RangeFunction::Rate), &typed, &single),
        "the tag left with the map's own collected drop"
    );
}

#[test]
fn info_sees_through_a_canonical_merge() {
    let out = grid(0, 60_000, 4);
    let info = NativeNode {
        expr: NativeExpr::Instant {
            input: Box::new(input_with_fields(1)),
            op: BoundInstant {
                lookback_ms: 300_000,
                offset_ms: 0,
                at_ms: None,
                value: InstantValue::InfoTimestamp,
                output_grid: Arc::clone(&out),
            },
        },
        output: evaluated(fields(1), Arc::clone(&out)),
    };
    let node = NativeNode {
        expr: NativeExpr::Info {
            base: Box::new(window_fields(input_with_fields(1), Arc::clone(&out), 1)),
            info: Box::new(merge_over(info)),
            selector: InfoSelector {
                name_matchers: Vec::new(),
                data_labels: Vec::new(),
                keep_unmatched: true,
            },
        },
        output: evaluated(fields(1), out),
    };
    node.validate()
        .expect("a merge above the info selection keeps its meaning");
}

#[test]
fn info_still_refuses_an_evaluated_value_vector() {
    let out = grid(0, 60_000, 4);
    let values = NativeNode {
        expr: NativeExpr::Instant {
            input: Box::new(input_with_fields(1)),
            op: BoundInstant {
                lookback_ms: 300_000,
                offset_ms: 0,
                at_ms: None,
                value: InstantValue::Sample,
                output_grid: Arc::clone(&out),
            },
        },
        output: evaluated(fields(1), Arc::clone(&out)),
    };
    let node = NativeNode {
        expr: NativeExpr::Info {
            base: Box::new(window_fields(input_with_fields(1), Arc::clone(&out), 1)),
            info: Box::new(merge_over(values)),
            selector: InfoSelector {
                name_matchers: Vec::new(),
                data_labels: Vec::new(),
                keep_unmatched: true,
            },
        },
        output: evaluated(fields(1), Arc::clone(&out)),
    };
    let error = node.validate().expect_err("a value vector is not a time");
    assert!(error.to_string().contains("not their values"), "{error}");
}

#[test]
fn native_tree_deeper_than_64_round_trips_and_validates() {
    fn nested_maps(map_count: usize) -> NativeTree {
        let mut node = input_on(grid(0, 60_000, 1));
        let output = node.output.clone();
        for _ in 0..map_count {
            node = NativeNode {
                expr: NativeExpr::Map {
                    input: Box::new(node),
                    op: BoundMap {
                        ops: Arc::new([MapOp::Math(MathOp::Abs)]),
                    },
                },
                output: output.clone(),
            };
        }
        NativeTree { root: node }
    }

    let deep = nested_maps(80);
    let checked = NativeTree::try_new(deep.root.clone()).unwrap();
    let bytes = postcard::to_stdvec(&checked).unwrap();
    let decoded: NativeTree = postcard::from_bytes(&bytes).unwrap();
    assert_eq!(checked, decoded);
    decoded.root().validate().unwrap();

    let mut invalid = nested_maps(80);
    invalid.root.output = NativeType::Scalar(grid(0, 60_000, 1));
    assert!(NativeTree::try_new(invalid.root.clone()).is_err());
    let bytes = postcard::to_stdvec(&invalid).unwrap();
    assert!(postcard::from_bytes::<NativeTree>(&bytes).is_err());
}

/// Postcard encodes a variant by its index and a `FusedSeries` carries the whole tree, so these
/// indices must not change. New variants are appended at the end.
#[test]
fn native_expr_variant_indices_are_a_wire_contract() {
    use crate::histogram_eval::HistogramFunction;

    // A node serializes its expression first, so this byte is also the node's and the tree's.
    fn tag(expr: &NativeExpr) -> u8 {
        let encoded = postcard::to_stdvec(expr).expect("a native expression encodes");
        *encoded.first().expect("a variant tag is the first byte")
    }

    let on_grid = || grid(0, 60_000, 1);
    let vector = || map_over(input_on(on_grid()));
    let scalar = || scalar_on(1.0, on_grid());
    let cases = [
        (
            NativeExpr::Input(BoundInput {
                source_index: 0,
                output: raw(),
                ordering: SeriesOrdering::KeyThenTime,
                time_unit: Default::default(),
            }),
            0u8,
            "Input",
        ),
        (NativeExpr::Scalar(BoundScalar { value: 1.0 }), 1, "Scalar"),
        (NativeExpr::EvalTime { date: None }, 2, "EvalTime"),
        (
            NativeExpr::VectorOf {
                input: Box::new(scalar()),
            },
            3,
            "VectorOf",
        ),
        (
            NativeExpr::Merge {
                input: Box::new(vector()),
            },
            5,
            "Merge",
        ),
        (
            NativeExpr::Timestamp {
                input: Box::new(vector()),
            },
            9,
            "Timestamp",
        ),
        (
            NativeExpr::Aggregate {
                input: Box::new(vector()),
                op: BoundAggregate {
                    kind: AggregateKind::Sum,
                    group: Grouping::By(Arc::new(["job".into()])),
                    stage: AggregateStage::Complete,
                    field_kind: FieldKind::Float,
                },
            },
            10,
            "Aggregate",
        ),
        (
            NativeExpr::ScalarOf {
                input: Box::new(vector()),
            },
            15,
            "ScalarOf",
        ),
        (
            NativeExpr::ParameterizedTopK {
                input: Box::new(vector()),
                op: BoundVectorOp::TopK {
                    k: 1.0,
                    top: true,
                    group: Grouping::By(Arc::from([])),
                },
                parameter: Box::new(scalar()),
            },
            16,
            "ParameterizedTopK",
        ),
        (
            NativeExpr::ParameterizedHistogram {
                input: Box::new(vector()),
                op: BoundVectorOp::Histogram(HistogramFunction::Quantile(0.9)),
                parameters: vec![scalar()],
            },
            17,
            "ParameterizedHistogram",
        ),
        (
            NativeExpr::ParameterizedAggregate {
                input: Box::new(vector()),
                op: BoundAggregate {
                    kind: AggregateKind::Quantile { quantile: 0.0 },
                    group: Grouping::By(Arc::new(["job".into()])),
                    stage: AggregateStage::Complete,
                    field_kind: FieldKind::Float,
                },
                parameter: Box::new(scalar()),
            },
            18,
            "ParameterizedAggregate",
        ),
        (
            NativeExpr::ParameterizedWindow {
                input: Box::new(input()),
                op: BoundWindow {
                    function: RangeFunction::QuantileOverTime(0.0),
                    window: RangeWindow {
                        range_ms: 300_000,
                        offset_ms: 0,
                        anchor_ms: None,
                        modifier: None,
                    },
                    input_grid: None,
                    output_grid: on_grid(),
                },
                parameter: Box::new(scalar_of_on(evaluated_field_input(1, on_grid()))),
            },
            19,
            "ParameterizedWindow",
        ),
    ];
    for (expr, index, variant) in cases {
        assert_eq!(index, tag(&expr), "{variant} changed the index it encodes");
    }
}

#[test]
fn native_tree_postcard_float_fidelity_round_trip() {
    for bits in [
        0x7ff8_0000_0000_0001,
        0,
        0x8000_0000_0000_0000,
        f64::INFINITY.to_bits(),
        f64::NEG_INFINITY.to_bits(),
        1,
    ] {
        let value = f64::from_bits(bits);
        let tree = NativeTree::try_new(scalar_on(value, grid(0, 1, 1))).unwrap();
        let decoded: NativeTree =
            postcard::from_bytes(&postcard::to_stdvec(&tree).unwrap()).unwrap();
        let NativeExpr::Scalar(value) = &decoded.root().expr else {
            panic!("scalar shape changed")
        };
        assert_eq!(value.value.to_bits(), bits);
    }
}

#[test]
fn native_tree_non_prefix_shapes_round_trip() {
    let grid = grid(0, 60_000, 4);
    let lhs = window_on(input(), None, Arc::clone(&grid));
    let rhs = window_on(input_with_fields(0), None, Arc::clone(&grid));
    let binary = NativeNode {
        expr: NativeExpr::Binary {
            left: Box::new(lhs.clone()),
            right: Box::new(rhs.clone()),
            matching: add(),
        },
        output: evaluated(Arc::new([]), Arc::clone(&grid)),
    };
    let aggregate = partial_aggregate(window_on(input(), None, Arc::clone(&grid)));
    let per_point_window = parameterized_window_on(
        input(),
        Arc::clone(&grid),
        scalar_of_on(evaluated_field_input(1, Arc::clone(&grid))),
    );
    let set = NativeNode {
        expr: NativeExpr::Set {
            left: Box::new(lhs),
            right: Box::new(rhs),
            op: super::BoundSetOp {
                op: SetOp::Or,
                labels: MatchingLabels::Ignoring(Vec::new()),
            },
        },
        output: evaluated(Arc::new([]), Arc::clone(&grid)),
    };
    let trees = vec![
        NativeTree::try_new(input()).unwrap(),
        NativeTree::try_new(input_on(Arc::clone(&grid))).unwrap(),
        NativeTree::try_new(scalar_on(3.0, Arc::clone(&grid))).unwrap(),
        NativeTree::try_new(binary).unwrap(),
        NativeTree::try_new(aggregate).unwrap(),
        NativeTree::try_new(per_point_window).unwrap(),
        NativeTree::try_new(set).unwrap(),
    ];
    for tree in trees {
        let decoded: NativeTree =
            postcard::from_bytes(&postcard::to_stdvec(&tree).unwrap()).unwrap();
        assert_eq!(decoded, tree);
    }
}

#[test]
fn independently_allocated_binding_mismatch_is_rejected() {
    let node = input_with_fields(1);
    let mut mismatch = node.clone();
    let NativeExpr::Input(binding) = &mut mismatch.expr else {
        unreachable!()
    };
    binding.output = NativeType::Samples(Arc::new(SeriesSchema {
        fields: fields(2),
        eval_grid: None,
    }));
    assert!(mismatch.validate().is_err());
}

/// Asserts the admission verdict for `node`, and that `NativeExecutionState::try_new` agrees.
fn assert_admission(node: NativeNode, admitted: bool, shape: &str) {
    use datafusion::execution::memory_pool::UnboundedMemoryPool;

    use crate::native::execute::NativeExecutionState;

    let tree = NativeTree::try_new(node)
        .unwrap_or_else(|error| panic!("{shape} is not a tree the compiler produces: {error}"));
    assert_eq!(super::native_tree_supported(&tree), admitted, "{shape}");
    assert_eq!(
        NativeExecutionState::try_new(&tree, Arc::new(UnboundedMemoryPool::default()), None)
            .is_ok(),
        admitted,
        "{shape}: the runtime does not agree with the admission predicate"
    );
}

/// A window over `inner` with `function` and `modifier` as written.
fn window_with(
    inner: NativeNode,
    input_grid: Option<Arc<EvalGrid>>,
    out: Arc<EvalGrid>,
    function: RangeFunction,
    modifier: Option<RangeModifier>,
) -> NativeNode {
    NativeNode {
        expr: NativeExpr::Window {
            input: Box::new(inner),
            op: BoundWindow {
                function,
                window: RangeWindow {
                    range_ms: 300_000,
                    offset_ms: 0,
                    anchor_ms: None,
                    modifier,
                },
                input_grid,
                output_grid: Arc::clone(&out),
            },
        },
        output: evaluated(Arc::new([]), out),
    }
}

#[test]
fn native_tree_supported_declines_the_shapes_the_runtime_refuses() {
    use crate::select::SortOrder;

    let out = grid(0, 60_000, 4);
    let interleaved = NativeNode {
        expr: NativeExpr::Input(BoundInput {
            output: evaluated(Arc::new([]), Arc::clone(&out)),
            source_index: 0,
            ordering: SeriesOrdering::Interleaved,
            time_unit: Default::default(),
        }),
        output: evaluated(Arc::new([]), Arc::clone(&out)),
    };
    let one_field = || window_fields(input_with_fields(1), Arc::clone(&out), 1);
    let two_fields = || window_fields(input_with_fields(2), Arc::clone(&out), 2);
    let vector = |inner: NativeNode, op| NativeNode {
        output: inner.output.clone(),
        expr: NativeExpr::Vector {
            input: Box::new(inner),
            op,
        },
    };
    let cases = vec![
        ("a root of raw samples", input()),
        (
            "an input leaf whose chunks may interleave",
            map_over(interleaved),
        ),
        (
            "scalar() over a vector of two fields",
            NativeNode {
                expr: NativeExpr::ScalarOf {
                    input: Box::new(two_fields()),
                },
                output: NativeType::Scalar(Arc::clone(&out)),
            },
        ),
        (
            "two constant operands",
            NativeNode {
                expr: NativeExpr::Binary {
                    left: Box::new(scalar_on(1.0, Arc::clone(&out))),
                    right: Box::new(scalar_on(2.0, Arc::clone(&out))),
                    matching: add(),
                },
                output: NativeType::Scalar(Arc::clone(&out)),
            },
        ),
        (
            "a scalar broadcast carrying a matching modifier",
            NativeNode {
                expr: NativeExpr::Binary {
                    left: Box::new(one_field()),
                    right: Box::new(scalar_on(1.0, Arc::clone(&out))),
                    matching: BinaryMatching {
                        labels: MatchingLabels::Ignoring(vec!["host".into()]),
                        ..add()
                    },
                },
                output: evaluated(fields(1), Arc::clone(&out)),
            },
        ),
        (
            "a scalar broadcast of bool arithmetic",
            NativeNode {
                expr: NativeExpr::Binary {
                    left: Box::new(one_field()),
                    right: Box::new(scalar_on(1.0, Arc::clone(&out))),
                    matching: BinaryMatching {
                        return_bool: true,
                        ..add()
                    },
                },
                output: evaluated(fields(1), Arc::clone(&out)),
            },
        ),
        (
            "a scalar broadcast carrying a cardinality modifier",
            NativeNode {
                expr: NativeExpr::Binary {
                    left: Box::new(one_field()),
                    right: Box::new(scalar_on(1.0, Arc::clone(&out))),
                    matching: BinaryMatching {
                        cardinality: Cardinality::ManyToOne(Vec::new()),
                        ..add()
                    },
                },
                output: evaluated(fields(1), Arc::clone(&out)),
            },
        ),
        (
            "a scalar broadcast filling missing values",
            NativeNode {
                expr: NativeExpr::Binary {
                    left: Box::new(one_field()),
                    right: Box::new(scalar_on(1.0, Arc::clone(&out))),
                    matching: BinaryMatching {
                        fill: FillValues {
                            lhs: Some(0.0),
                            rhs: None,
                        },
                        ..add()
                    },
                },
                output: evaluated(fields(1), Arc::clone(&out)),
            },
        ),
        (
            "an aggregate whose `by` names a value field",
            aggregate_with(
                one_field(),
                Arc::clone(&out),
                AggregateKind::Sum,
                Grouping::By(Arc::new(["f0".into()])),
                AggregateStage::Complete,
            ),
        ),
        (
            "topk over a vector of two fields",
            vector(
                two_fields(),
                BoundVectorOp::TopK {
                    k: 1.0,
                    top: true,
                    group: Grouping::By(Arc::new([])),
                },
            ),
        ),
        (
            "topk grouped by a value field",
            vector(
                one_field(),
                BoundVectorOp::TopK {
                    k: 1.0,
                    top: true,
                    group: Grouping::By(Arc::new(["f0".into()])),
                },
            ),
        ),
        (
            "sort over a vector of two fields",
            vector(two_fields(), BoundVectorOp::Sort(SortOrder::Asc)),
        ),
        (
            "count_values under an empty label",
            vector(
                one_field(),
                BoundVectorOp::CountValues {
                    label: Arc::from(""),
                    group: Grouping::By(Arc::new([])),
                },
            ),
        ),
        (
            "a parameterized topk over a vector of two fields",
            NativeNode {
                expr: NativeExpr::ParameterizedTopK {
                    input: Box::new(two_fields()),
                    op: BoundVectorOp::TopK {
                        k: 0.0,
                        top: true,
                        group: Grouping::By(Arc::new([])),
                    },
                    parameter: Box::new(scalar_on(1.0, Arc::clone(&out))),
                },
                output: evaluated(fields(2), Arc::clone(&out)),
            },
        ),
        (
            "an anchored window over evaluated input",
            window_with(
                input_on(Arc::clone(&out)),
                Some(Arc::clone(&out)),
                Arc::clone(&out),
                RangeFunction::Rate,
                Some(RangeModifier::Anchored {
                    lookback_ms: 60_000,
                }),
            ),
        ),
        (
            "a smoothed window over a function its kernel does not correct",
            window_with(
                input(),
                None,
                Arc::clone(&out),
                RangeFunction::SumOverTime,
                Some(RangeModifier::Smoothed {
                    lookback_ms: 60_000,
                }),
            ),
        ),
        (
            "an anchored window over a function its kernel does not correct",
            window_with(
                input(),
                None,
                Arc::clone(&out),
                RangeFunction::SumOverTime,
                Some(RangeModifier::Anchored {
                    lookback_ms: 60_000,
                }),
            ),
        ),
        (
            "a window with a negative modifier lookback",
            window_with(
                input(),
                None,
                Arc::clone(&out),
                RangeFunction::Rate,
                Some(RangeModifier::Anchored { lookback_ms: -1 }),
            ),
        ),
    ];
    for (shape, node) in cases {
        assert_admission(node, false, shape);
    }
}

/// Each case nests an aggregate grouped by a value field under a node the runtime builds, so
/// admission must recurse into every input and parameter.
#[test]
fn native_tree_supported_declines_a_refused_shape_nested_under_another() {
    let out = grid(0, 60_000, 4);
    let one_field = || window_fields(input_with_fields(1), Arc::clone(&out), 1);
    let refused = || {
        aggregate_with(
            one_field(),
            Arc::clone(&out),
            AggregateKind::Sum,
            Grouping::By(Arc::new(["f0".into()])),
            AggregateStage::Complete,
        )
    };
    let info_times = || {
        merge_over(NativeNode {
            expr: NativeExpr::Instant {
                input: Box::new(input_with_fields(1)),
                op: BoundInstant {
                    lookback_ms: 300_000,
                    offset_ms: 0,
                    at_ms: None,
                    value: InstantValue::InfoTimestamp,
                    output_grid: Arc::clone(&out),
                },
            },
            output: evaluated(fields(1), Arc::clone(&out)),
        })
    };
    let cases = vec![
        (
            "a refused shape under a binary operation",
            NativeNode {
                expr: NativeExpr::Binary {
                    left: Box::new(refused()),
                    right: Box::new(one_field()),
                    matching: add(),
                },
                output: evaluated(fields(1), Arc::clone(&out)),
            },
        ),
        (
            "a refused shape under a set operation",
            NativeNode {
                expr: NativeExpr::Set {
                    left: Box::new(refused()),
                    right: Box::new(one_field()),
                    op: super::BoundSetOp {
                        op: SetOp::Or,
                        labels: MatchingLabels::Ignoring(Vec::new()),
                    },
                },
                output: evaluated(fields(1), Arc::clone(&out)),
            },
        ),
        (
            "a refused shape under info",
            NativeNode {
                expr: NativeExpr::Info {
                    base: Box::new(refused()),
                    info: Box::new(info_times()),
                    selector: InfoSelector {
                        name_matchers: Vec::new(),
                        data_labels: Vec::new(),
                        keep_unmatched: true,
                    },
                },
                output: evaluated(fields(1), Arc::clone(&out)),
            },
        ),
        (
            "a refused shape under an aggregate",
            aggregate_with(
                refused(),
                Arc::clone(&out),
                AggregateKind::Sum,
                Grouping::By(Arc::new(["job".into()])),
                AggregateStage::Complete,
            ),
        ),
        (
            "a refused shape under a parameterized topk",
            NativeNode {
                expr: NativeExpr::ParameterizedTopK {
                    input: Box::new(refused()),
                    op: BoundVectorOp::TopK {
                        k: 0.0,
                        top: true,
                        group: Grouping::By(Arc::new([])),
                    },
                    parameter: Box::new(scalar_on(1.0, Arc::clone(&out))),
                },
                output: evaluated(fields(1), Arc::clone(&out)),
            },
        ),
    ];
    for (shape, node) in cases {
        assert_admission(node, false, shape);
    }
}

/// A window whose fold offset does not fit in `i64` is refused by admission as well as the runtime;
/// a horizon merely wider than `i64` is admitted, since only differences from it are read.
#[test]
fn native_tree_supported_declines_the_fold_offsets_that_overflow() {
    // `predict_linear(some_metric[1m] @ 0, 60)` over a grid starting at 5e18 ms.
    let far = grid(5_000_000_000_000_000_000, 5_000, 3);
    let window = |function: RangeFunction, anchor_ms: Option<i64>, out: Arc<EvalGrid>| NativeNode {
        expr: NativeExpr::Window {
            input: Box::new(input()),
            op: BoundWindow {
                function,
                window: RangeWindow {
                    range_ms: 60_000,
                    offset_ms: 0,
                    anchor_ms,
                    modifier: None,
                },
                input_grid: None,
                output_grid: Arc::clone(&out),
            },
        },
        output: evaluated(Arc::new([]), out),
    };
    let horizon = window(
        RangeFunction::PredictLinear(60.0),
        Some(0),
        Arc::clone(&far),
    );
    assert_admission(
        horizon,
        true,
        "a predict_linear horizon past i64 over a fitting fold offset",
    );
    // `@ -5e18` over that grid is a 1e19 ms fold offset on its own, so even `rate` refuses it.
    let anchored = window(
        RangeFunction::Rate,
        Some(-5_000_000_000_000_000_000),
        Arc::clone(&far),
    );
    assert_admission(anchored, false, "an `@` anchor whose fold offset overflows");
    let anchored_horizon = window(
        RangeFunction::PredictLinear(60.0),
        Some(-5_000_000_000_000_000_000),
        Arc::clone(&far),
    );
    assert_admission(
        anchored_horizon,
        false,
        "a predict_linear horizon whose fold offset overflows",
    );
    let fitting = window(
        RangeFunction::PredictLinear(60.0),
        Some(0),
        grid(0, 5_000, 3),
    );
    assert_admission(fitting, true, "a predict_linear horizon near the epoch");
}

#[test]
fn native_tree_supported_admits_the_shapes_the_runtime_builds() {
    use crate::select::SortOrder;

    let out = grid(0, 60_000, 4);
    let one_field = || window_fields(input_with_fields(1), Arc::clone(&out), 1);
    let two_fields = || window_fields(input_with_fields(2), Arc::clone(&out), 2);
    let vector = |inner: NativeNode, op| NativeNode {
        output: inner.output.clone(),
        expr: NativeExpr::Vector {
            input: Box::new(inner),
            op,
        },
    };
    let cases = vec![
        ("an evaluated input leaf", input_on(Arc::clone(&out))),
        (
            "the quantile aggregate",
            aggregate_with(
                one_field(),
                Arc::clone(&out),
                AggregateKind::Quantile { quantile: 0.9 },
                Grouping::By(Arc::new(["job".into()])),
                AggregateStage::Complete,
            ),
        ),
        ("a constant root", scalar_on(3.0, Arc::clone(&out))),
        (
            "an evaluation-time root",
            NativeNode {
                expr: NativeExpr::EvalTime { date: None },
                output: NativeType::Scalar(Arc::clone(&out)),
            },
        ),
        ("a window over raw samples", window_over(input(), None)),
        (
            "an instant selection over raw samples",
            NativeNode {
                expr: NativeExpr::Instant {
                    input: Box::new(input()),
                    op: BoundInstant {
                        lookback_ms: 300_000,
                        offset_ms: 0,
                        at_ms: None,
                        value: InstantValue::Sample,
                        output_grid: Arc::clone(&out),
                    },
                },
                output: evaluated(Arc::new([]), Arc::clone(&out)),
            },
        ),
        (
            "a merge of an evaluated vector",
            NativeNode {
                expr: NativeExpr::Merge {
                    input: Box::new(one_field()),
                },
                output: evaluated(fields(1), Arc::clone(&out)),
            },
        ),
        (
            "a map over an evaluated vector",
            map_over(input_on(Arc::clone(&out))),
        ),
        (
            "scalar() over a vector of one field",
            NativeNode {
                expr: NativeExpr::ScalarOf {
                    input: Box::new(one_field()),
                },
                output: NativeType::Scalar(Arc::clone(&out)),
            },
        ),
        (
            "vector(s)",
            NativeNode {
                expr: NativeExpr::VectorOf {
                    input: Box::new(scalar_on(1.0, Arc::clone(&out))),
                },
                output: evaluated(fields(1), Arc::clone(&out)),
            },
        ),
        (
            "an aggregate whose `by` names a label",
            NativeNode {
                expr: NativeExpr::Aggregate {
                    input: Box::new(one_field()),
                    op: BoundAggregate {
                        kind: AggregateKind::Sum,
                        group: Grouping::By(Arc::new(["job".into()])),
                        stage: AggregateStage::Complete,
                        field_kind: FieldKind::Float,
                    },
                },
                output: evaluated(fields(1), Arc::clone(&out)),
            },
        ),
        (
            "a partial aggregate root",
            partial_aggregate(window_over(input(), None)),
        ),
        (
            "a final aggregate over partial state",
            final_aggregate(partial_aggregate(window_over(input(), None))),
        ),
        (
            "two evaluated vectors",
            NativeNode {
                expr: NativeExpr::Binary {
                    left: Box::new(one_field()),
                    right: Box::new(one_field()),
                    matching: add(),
                },
                output: evaluated(fields(1), Arc::clone(&out)),
            },
        ),
        (
            "two evaluated vectors under a cardinality modifier",
            NativeNode {
                expr: NativeExpr::Binary {
                    left: Box::new(one_field()),
                    right: Box::new(one_field()),
                    matching: BinaryMatching {
                        cardinality: Cardinality::ManyToOne(Vec::new()),
                        labels: MatchingLabels::On(vec!["job".into()]),
                        ..add()
                    },
                },
                output: evaluated(fields(1), Arc::clone(&out)),
            },
        ),
        (
            "a scalar broadcast",
            NativeNode {
                expr: NativeExpr::Binary {
                    left: Box::new(one_field()),
                    right: Box::new(scalar_on(1.0, Arc::clone(&out))),
                    matching: add(),
                },
                output: evaluated(fields(1), Arc::clone(&out)),
            },
        ),
        (
            "a set operation over two evaluated vectors",
            NativeNode {
                expr: NativeExpr::Set {
                    left: Box::new(one_field()),
                    right: Box::new(one_field()),
                    op: super::BoundSetOp {
                        op: SetOp::Or,
                        labels: MatchingLabels::Ignoring(Vec::new()),
                    },
                },
                output: evaluated(fields(1), Arc::clone(&out)),
            },
        ),
        (
            "topk over a vector of one field",
            vector(
                one_field(),
                BoundVectorOp::TopK {
                    k: 1.0,
                    top: true,
                    group: Grouping::By(Arc::new([])),
                },
            ),
        ),
        (
            "count_values naming its own value field",
            vector(
                one_field(),
                BoundVectorOp::CountValues {
                    label: Arc::from("f0"),
                    group: Grouping::By(Arc::new(["f0".into()])),
                },
            ),
        ),
        (
            "sort_by_label over a vector of two fields",
            vector(
                two_fields(),
                BoundVectorOp::Sort(SortOrder::ByLabel(vec!["f0".into()])),
            ),
        ),
        (
            "limit_ratio over a vector of two fields",
            vector(two_fields(), BoundVectorOp::LimitRatio { ratio: 0.5 }),
        ),
        (
            "absent over a vector of two fields",
            vector(
                two_fields(),
                BoundVectorOp::Absent {
                    labels: datatypes::series::SeriesLabels::try_new(None, Vec::new()).unwrap(),
                },
            ),
        ),
        (
            "a window without a modifier",
            window_with(input(), None, Arc::clone(&out), RangeFunction::Rate, None),
        ),
        (
            "a smoothed window over a function its kernel corrects",
            window_with(
                input(),
                None,
                Arc::clone(&out),
                RangeFunction::Rate,
                Some(RangeModifier::Smoothed {
                    lookback_ms: 60_000,
                }),
            ),
        ),
    ];
    for (shape, node) in cases {
        assert_admission(node, true, shape);
    }
}

/// The field count `inner` carries, which a complete aggregate reports unchanged.
fn inner_field_count(inner: &NativeNode) -> usize {
    inner
        .output
        .samples()
        .map_or(0, |schema| schema.fields.len())
}

#[test]
fn aggregate_state_binding_follows_the_input_kind() {
    for (kind, numeric, histogram) in [
        (
            AggregateKind::Sum,
            AggregateStateKind::Sum,
            AggregateStateKind::HistogramSum,
        ),
        (
            AggregateKind::Avg,
            AggregateStateKind::Avg,
            AggregateStateKind::HistogramAvg,
        ),
    ] {
        let (float_kind, float_components) =
            aggregate_state_binding(kind, FieldKind::Float).expect("a numeric state");
        assert_eq!(float_kind, numeric, "{kind:?}");
        let (histogram_kind, histogram_components) =
            aggregate_state_binding(kind, FieldKind::Histogram).expect("a histogram state");
        assert_eq!(histogram_kind, histogram, "{kind:?}");
        assert_eq!(histogram_components, histogram.components().to_vec());
        assert_ne!(
            float_components, histogram_components,
            "{kind:?} binds one layout, not two"
        );
        assert!(
            !float_components.contains(&StateComponent::HistogramValue),
            "{kind:?} keeps numeric components over a numeric input"
        );
        assert!(
            histogram_components.contains(&StateComponent::HistogramValue),
            "{kind:?} keeps the payload over a histogram input"
        );
    }
    // A count is a count of samples, so it keeps numeric state over histograms.
    for kind in [
        AggregateKind::Count,
        AggregateKind::Min,
        AggregateKind::Max,
        AggregateKind::Group,
        AggregateKind::Stddev,
        AggregateKind::Stdvar,
    ] {
        assert_eq!(
            aggregate_state_binding(kind, FieldKind::Histogram),
            aggregate_state_binding(kind, FieldKind::Float),
            "{kind:?}"
        );
    }
    for field_kind in [FieldKind::Float, FieldKind::Histogram] {
        assert!(
            aggregate_state_binding(AggregateKind::Quantile { quantile: 0.5 }, field_kind)
                .is_none()
        );
    }
}
