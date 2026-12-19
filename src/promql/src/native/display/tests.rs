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

use datatypes::series::samples::{FieldSpec, SeriesSchema};
use datatypes::series::time::{EvalGrid, GridSpec};
use datatypes::series::{Label, SeriesLabels, SeriesOrdering};

use datafusion::execution::memory_pool::UnboundedMemoryPool;
use datafusion::physical_plan::metrics::ExecutionPlanMetricsSet;

use super::super::plan::{
    AggregateKind, AggregateStage, BoundAggregate, BoundInput, BoundInstant, BoundMap, BoundScalar,
    BoundSetOp, BoundVectorOp, BoundWindow, Grouping, NativeExpr, NativeNode, NativeTree,
    NativeType, ParameterizedOp,
};
use super::{ROOT_PATH, child_segments};
use crate::extension_plan::FieldKind;
use crate::info::InfoSelector;
use crate::map::MathOp;
use crate::native::execute::NativeExecutionState;
use crate::native::metrics::{NodeMetrics, NodeMetricsSnapshot};
use crate::native::plan::{InstantValue, MapOp};
use crate::range_eval::{RangeFunction, RangeModifier, RangeWindow};
use crate::select::SortOrder;
use crate::vector_match::{
    BinaryMatching, BinaryOp, Cardinality, FillValues, MatchingLabels, SetOp,
};

fn grid(start: i64, step: i64, len: u64) -> Arc<EvalGrid> {
    Arc::new(EvalGrid::try_new(GridSpec::try_new(start, step, len).unwrap()).unwrap())
}

fn fields() -> Arc<[FieldSpec]> {
    Arc::new([FieldSpec {
        name: "value".into(),
    }])
}

fn evaluated(grid: Arc<EvalGrid>) -> NativeType {
    NativeType::Samples(Arc::new(SeriesSchema {
        fields: fields(),
        eval_grid: Some(grid),
    }))
}

fn raw_input() -> NativeNode {
    let output = NativeType::Samples(Arc::new(SeriesSchema {
        fields: fields(),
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

fn window_over(
    inner: NativeNode,
    function: RangeFunction,
    range_ms: i64,
    offset_ms: i64,
    anchor_ms: Option<i64>,
    out: Arc<EvalGrid>,
) -> NativeNode {
    NativeNode {
        expr: NativeExpr::Window {
            input: Box::new(inner),
            op: BoundWindow {
                function,
                window: RangeWindow {
                    range_ms,
                    offset_ms,
                    anchor_ms,
                    modifier: None,
                },
                input_grid: None,
                output_grid: Arc::clone(&out),
            },
        },
        output: evaluated(out),
    }
}

fn map(inner: NativeNode, ops: Vec<MathOp>) -> NativeNode {
    let out = inner.output.grid().expect("a map needs a grid").clone();
    NativeNode {
        expr: NativeExpr::Map {
            input: Box::new(inner),
            op: BoundMap {
                ops: ops.into_iter().map(MapOp::Math).collect(),
            },
        },
        output: evaluated(out),
    }
}

fn shown(lines: &[&str]) -> String {
    lines.join("\n")
}

#[test]
fn a_tree_is_plan_lines_only() {
    let tree = NativeTree::try_new(raw_input()).unwrap();

    assert_eq!(tree.to_string(), shown(&["Input: raw samples source=0"]));
    assert_eq!(
        NativeTree::try_new(window_over(
            raw_input(),
            RangeFunction::Rate,
            300_000,
            0,
            None,
            grid(0, 60_000, 4),
        ))
        .unwrap()
        .to_string(),
        shown(&[
            "Window: rate [300000ms] offset 0 anchor - on grid 0/60000x4",
            "  Input: raw samples source=0",
        ])
    );
}

#[test]
fn a_map_nests_below_the_window_it_maps() {
    let tree = NativeTree::try_new(map(
        window_over(
            raw_input(),
            RangeFunction::Rate,
            300_000,
            60_000,
            None,
            grid(0, 60_000, 4),
        ),
        vec![MathOp::Abs, MathOp::Round { nearest: 3.0 }],
    ))
    .unwrap();

    assert_eq!(
        tree.to_string(),
        shown(&[
            "Map: abs, round 3",
            "  Window: rate [300000ms] offset 60000 anchor - on grid 0/60000x4",
            "    Input: raw samples source=0",
        ])
    );
}

#[test]
fn a_window_names_its_constant_argument_and_its_anchor() {
    let tree = NativeTree::try_new(window_over(
        raw_input(),
        RangeFunction::QuantileOverTime(0.9),
        60_000,
        0,
        Some(42),
        grid(1_000, 60_000, 4),
    ))
    .unwrap();

    assert_eq!(
        tree.to_string(),
        shown(&[
            "Window: quantile_over_time 0.9 [60000ms] offset 0 anchor 42 on grid 1000/60000x4",
            "  Input: raw samples source=0",
        ])
    );
}

#[test]
fn an_input_reports_whether_it_is_raw_and_what_ordering_it_guarantees() {
    let contiguous = NativeType::Samples(Arc::new(SeriesSchema {
        fields: fields(),
        eval_grid: Some(grid(0, 60_000, 4)),
    }));
    let evaluated_input = NativeNode {
        expr: NativeExpr::Input(BoundInput {
            output: contiguous.clone(),
            source_index: 0,
            ordering: SeriesOrdering::Contiguous,
            time_unit: Default::default(),
        }),
        output: contiguous,
    };
    let tree = NativeTree::try_new(evaluated_input).unwrap();
    assert_eq!(
        tree.to_string(),
        shown(&["Input: evaluated samples source=0, contiguous",])
    );

    let interleaved = NativeType::Samples(Arc::new(SeriesSchema {
        fields: fields(),
        eval_grid: None,
    }));
    let raw_input = NativeNode {
        expr: NativeExpr::Input(BoundInput {
            output: interleaved.clone(),
            source_index: 0,
            ordering: SeriesOrdering::Interleaved,
            time_unit: Default::default(),
        }),
        output: interleaved,
    };
    let tree = NativeTree::try_new(raw_input).unwrap();
    assert_eq!(
        tree.to_string(),
        shown(&["Input: raw samples source=0, interleaved"])
    );
}

#[test]
fn a_scalar_and_an_instant_line_show_what_they_hold() {
    let out = grid(0, 60_000, 4);
    let scalar = NativeNode {
        expr: NativeExpr::Scalar(BoundScalar { value: 2.0 }),
        output: NativeType::Scalar(Arc::clone(&out)),
    };
    let tree = NativeTree::try_new(scalar).unwrap();
    assert_eq!(tree.to_string(), shown(&["Scalar: 2"]));

    let instant = NativeNode {
        expr: NativeExpr::Instant {
            input: Box::new(raw_input()),
            op: BoundInstant {
                lookback_ms: 300_000,
                offset_ms: 60_000,
                at_ms: None,
                value: InstantValue::Sample,
                output_grid: Arc::clone(&out),
            },
        },
        output: evaluated(out),
    };
    let tree = NativeTree::try_new(instant).unwrap();
    assert_eq!(
        tree.to_string(),
        shown(&[
            "Instant: lookback 300000ms offset 60000 on grid 0/60000x4",
            "  Input: raw samples source=0",
        ])
    );
}

#[test]
fn an_aggregate_and_a_binary_name_their_binding() {
    let out = grid(0, 60_000, 4);
    for (group, root) in [
        (
            Grouping::By(Arc::new(["job".into()])),
            "Aggregate: sum by [job] complete",
        ),
        (
            Grouping::Without(Arc::new(["job".into()])),
            "Aggregate: sum without [job] complete",
        ),
    ] {
        let aggregate = NativeNode {
            expr: NativeExpr::Aggregate {
                input: Box::new(window_over(
                    raw_input(),
                    RangeFunction::Rate,
                    300_000,
                    0,
                    None,
                    Arc::clone(&out),
                )),
                op: BoundAggregate {
                    kind: AggregateKind::Sum,
                    group,
                    stage: AggregateStage::Complete,
                    field_kind: FieldKind::Float,
                },
            },
            output: evaluated(Arc::clone(&out)),
        };
        assert_eq!(
            NativeTree::try_new(aggregate).unwrap().to_string(),
            shown(&[
                root,
                "  Window: rate [300000ms] offset 0 anchor - on grid 0/60000x4",
                "    Input: raw samples source=0",
            ])
        );
    }

    // A broadcast never consults its matching, but the display still prints the binding.
    let binary = NativeNode {
        expr: NativeExpr::Binary {
            left: Box::new(NativeNode {
                expr: NativeExpr::Scalar(BoundScalar { value: 2.0 }),
                output: NativeType::Scalar(Arc::clone(&out)),
            }),
            right: Box::new(window_over(
                raw_input(),
                RangeFunction::Rate,
                300_000,
                0,
                None,
                Arc::clone(&out),
            )),
            matching: BinaryMatching {
                op: BinaryOp::Add,
                return_bool: false,
                labels: MatchingLabels::Ignoring(Vec::new()),
                cardinality: Cardinality::OneToOne,
                fill: FillValues::default(),
            },
        },
        output: evaluated(out),
    };
    let tree = NativeTree::try_new(binary.clone()).unwrap();
    assert_eq!(
        tree.to_string(),
        shown(&[
            "Binary: + ignoring [] one-to-one",
            "  Scalar: 2",
            "  Window: rate [300000ms] offset 0 anchor - on grid 0/60000x4",
            "    Input: raw samples source=0",
        ])
    );

    // Fill values change the result, so a set one is part of the binding shown.
    let mut filled = binary;
    let NativeExpr::Binary { matching, .. } = &mut filled.expr else {
        unreachable!()
    };
    matching.fill.rhs = Some(0.5);
    assert_eq!(
        NativeTree::try_new(filled)
            .unwrap()
            .to_string()
            .lines()
            .next(),
        Some("Binary: + ignoring [] one-to-one fill_right 0.5")
    );
}

/// The logical plan compares fused nodes by this rendering, so set operators and `on`/`ignoring`
/// must not read alike.
#[test]
fn a_set_operation_names_its_operator_and_labels() {
    let out = grid(0, 60_000, 4);
    let operand = || {
        window_over(
            raw_input(),
            RangeFunction::Rate,
            300_000,
            0,
            None,
            Arc::clone(&out),
        )
    };
    let root_line = |op: SetOp, labels: MatchingLabels| {
        let tree = NativeTree::try_new(NativeNode {
            expr: NativeExpr::Set {
                left: Box::new(operand()),
                right: Box::new(operand()),
                op: BoundSetOp { op, labels },
            },
            output: evaluated(Arc::clone(&out)),
        })
        .unwrap();
        tree.to_string().lines().next().unwrap().to_string()
    };
    assert_eq!(
        root_line(SetOp::And, MatchingLabels::On(vec!["job".into()])),
        "Set: and on [job]"
    );
    assert_eq!(
        root_line(SetOp::Or, MatchingLabels::Ignoring(vec!["job".into()])),
        "Set: or ignoring [job]"
    );
    assert_eq!(
        root_line(SetOp::Unless, MatchingLabels::Ignoring(Vec::new())),
        "Set: unless ignoring []"
    );
}

#[test]
fn instant_at_and_timestamp_are_displayed() {
    let out = grid(0, 60_000, 4);
    let instant = NativeNode {
        expr: NativeExpr::Instant {
            input: Box::new(raw_input()),
            op: BoundInstant {
                lookback_ms: 300_000,
                offset_ms: 0,
                at_ms: Some(1_234),
                value: InstantValue::Timestamp,
                output_grid: Arc::clone(&out),
            },
        },
        output: evaluated(out),
    };
    assert_eq!(
        NativeTree::try_new(instant).unwrap().to_string(),
        shown(&[
            "Instant: lookback 300000ms offset 0 on grid 0/60000x4 @ 1234ms timestamp",
            "  Input: raw samples source=0",
        ])
    );
}

#[test]
fn a_vector_operation_names_its_binding() {
    let out = grid(0, 60_000, 4);
    let window = window_over(
        raw_input(),
        RangeFunction::Rate,
        300_000,
        0,
        None,
        Arc::clone(&out),
    );
    let lines = [
        (
            BoundVectorOp::TopK {
                k: 3.0,
                top: false,
                group: Grouping::Without(Arc::new(["job".into()])),
            },
            "Vector: bottomk 3 without [job]",
        ),
        (
            BoundVectorOp::LimitK {
                k: 2.0,
                group: Grouping::By(Arc::new([])),
            },
            "Vector: limitk 2 by []",
        ),
        (
            BoundVectorOp::LimitRatio { ratio: -0.5 },
            "Vector: limit_ratio -0.5",
        ),
        (
            BoundVectorOp::Sort(SortOrder::ByLabelDesc(vec!["job".into(), "le".into()])),
            "Vector: sort_by_label_desc [job, le]",
        ),
        (
            BoundVectorOp::Absent {
                labels: SeriesLabels::try_new(
                    None,
                    vec![Label {
                        name: "job".into(),
                        value: "x".into(),
                    }],
                )
                .unwrap(),
            },
            r#"Vector: absent {job="x"}"#,
        ),
        (
            BoundVectorOp::CountValues {
                label: "value".into(),
                group: Grouping::Without(Arc::new(["job".into()])),
            },
            r#"Vector: count_values "value" without [job]"#,
        ),
    ];
    for (op, line) in lines {
        let tree = NativeTree::try_new(NativeNode {
            expr: NativeExpr::Vector {
                input: Box::new(window.clone()),
                op,
            },
            output: evaluated(Arc::clone(&out)),
        })
        .unwrap();
        assert_eq!(tree.to_string().lines().next(), Some(line));
    }
}

#[test]
fn a_modified_window_names_its_modifier() {
    let out = grid(0, 60_000, 4);
    let mut node = window_over(
        raw_input(),
        RangeFunction::Rate,
        300_000,
        0,
        None,
        Arc::clone(&out),
    );
    let NativeExpr::Window { op, .. } = &mut node.expr else {
        unreachable!()
    };
    op.window.modifier = Some(RangeModifier::Smoothed {
        lookback_ms: 300_000,
    });
    let tree = NativeTree::try_new(node).unwrap();
    assert_eq!(
        tree.to_string().lines().next(),
        Some(
            "Window: rate [300000ms] smoothed lookback 300000ms offset 0 anchor - on grid \
             0/60000x4"
        )
    );
}

fn aggregate_over_window(out: Arc<EvalGrid>) -> NativeTree {
    NativeTree::try_new(NativeNode {
        expr: NativeExpr::Aggregate {
            input: Box::new(window_over(
                raw_input(),
                RangeFunction::Rate,
                300_000,
                0,
                None,
                Arc::clone(&out),
            )),
            op: BoundAggregate {
                kind: AggregateKind::Sum,
                group: Grouping::By(Arc::new(["job".into()])),
                stage: AggregateStage::Complete,
                field_kind: FieldKind::Histogram,
            },
        },
        output: evaluated(out),
    })
    .unwrap()
}

#[test]
fn each_node_shows_only_the_figures_it_recorded() {
    let tree = aggregate_over_window(grid(0, 60_000, 4));
    let set = ExecutionPlanMetricsSet::new();

    let aggregate = NodeMetrics::default();
    aggregate.record_completed_series(120);
    aggregate.register("root", &set, 0);
    let window = NodeMetrics::default();
    window.record_output(4, 7200);
    window.register("root.input", &set, 0);
    let input = NodeMetrics::default();
    input.record_input(1, 1_486_080);
    input.register("root.input.input", &set, 0);

    let metrics = NodeMetricsSnapshot::read(&set);
    assert_eq!(
        tree.display_with(&metrics).to_string(),
        shown(&[
            "Aggregate: sum by [job] complete, metrics=[completed_series: 120]",
            "  Window: rate [300000ms] offset 0 anchor - on grid 0/60000x4, \
             metrics=[output_batches: 4, output_values: 7200]",
            "    Input: raw samples source=0, metrics=[input_batches: 1, input_samples: 1486080]",
        ])
    );
}

#[test]
fn a_tree_that_recorded_nothing_shows_no_figures() {
    let tree = aggregate_over_window(grid(0, 60_000, 4));

    assert_eq!(
        tree.display_with(&NodeMetricsSnapshot::default())
            .to_string(),
        tree.to_string()
    );
    assert!(!tree.to_string().contains("metrics="));
}

/// The display reads each node's figures at the path the runtime registered them under, including
/// `info`, whose `base` and `info` the runtime registers as `left` and `right`.
#[test]
fn every_child_is_read_from_the_path_the_runtime_registers() {
    let out = grid(0, 60_000, 4);
    let window = || {
        window_over(
            raw_input(),
            RangeFunction::Rate,
            300_000,
            0,
            None,
            Arc::clone(&out),
        )
    };
    let scalar = NativeNode {
        expr: NativeExpr::Scalar(BoundScalar { value: 2.0 }),
        output: NativeType::Scalar(Arc::clone(&out)),
    };
    let clamped = NativeNode {
        expr: NativeExpr::ParameterizedMap {
            input: Box::new(window()),
            op: ParameterizedOp::Clamp,
            parameters: vec![scalar.clone(), scalar],
        },
        output: evaluated(Arc::clone(&out)),
    };
    let tree = NativeTree::try_new(NativeNode {
        expr: NativeExpr::Info {
            base: Box::new(clamped),
            info: Box::new(NativeNode {
                expr: NativeExpr::Instant {
                    input: Box::new(raw_input()),
                    op: BoundInstant {
                        lookback_ms: 300_000,
                        offset_ms: 0,
                        at_ms: None,
                        value: InstantValue::InfoTimestamp,
                        output_grid: Arc::clone(&out),
                    },
                },
                output: evaluated(Arc::clone(&out)),
            }),
            selector: InfoSelector {
                name_matchers: Vec::new(),
                data_labels: Vec::new(),
                keep_unmatched: false,
            },
        },
        output: evaluated(out),
    })
    .unwrap();
    let state =
        NativeExecutionState::try_new(&tree, Arc::new(UnboundedMemoryPool::default()), None)
            .unwrap();
    let set = ExecutionPlanMetricsSet::new();
    state.register_metrics(&set, 0);
    let metrics = NodeMetricsSnapshot::read(&set);

    fn assert_registered(node: &NativeNode, path: &str, metrics: &NodeMetricsSnapshot) {
        assert!(!metrics.of(path).is_empty(), "nothing registered at {path}");
        for (child, segment) in child_segments(node) {
            assert_registered(child, &format!("{path}.{segment}"), metrics);
        }
    }
    assert_registered(tree.root(), ROOT_PATH, &metrics);
}
