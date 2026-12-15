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

mod arithmetic;
mod broadcast;
mod comparison;
mod go_math;
mod math_functions;
mod prometheus;

use std::sync::Arc;

use common_query::prometheus::PROMETHEUS_STALE_NAN_BITS;
use datafusion::functions::math;
use datafusion_common::config::ConfigOptions;
use datafusion_expr::{ColumnarValue, ScalarFunctionArgs};
use datatypes::arrow::array::{AsArray, UInt32Array};
use datatypes::arrow::buffer::NullBuffer;
use datatypes::arrow::datatypes::{DataType, Field, Float64Type};
use datatypes::series::histogram::{
    BucketSideView, CounterResetHint, HistogramBatch, HistogramBatchBuilder, HistogramView,
};
use datatypes::series::samples::{FieldSpec, HistogramSamples, SampleRef};
use datatypes::series::time::{EvalGrid, GridRange, GridSpan, GridSpec};
use datatypes::series::{Label, SeriesLabels};

use super::*;
use crate::functions::IeeeSqrt;

fn schema(names: &[&str]) -> SeriesSchema {
    SeriesSchema {
        fields: names
            .iter()
            .map(|name| FieldSpec {
                name: (*name).into(),
            })
            .collect(),
        eval_grid: Some(Arc::new(
            EvalGrid::try_new(GridSpec::try_new(1000, 500, 64).unwrap()).unwrap(),
        )),
    }
}

fn series(schema: &SeriesSchema, start: usize, fields: Vec<Samples>) -> Series {
    let time = TimeAxis::Grid(
        GridRange::try_new(schema.eval_grid.clone().unwrap(), start, fields[0].len()).unwrap(),
    );
    let metric = SeriesLabels::try_new(
        Some("requests".into()),
        vec![
            Label {
                name: "host".into(),
                value: "a".into(),
            },
            Label {
                name: "empty".into(),
                value: "".into(),
            },
        ],
    )
    .unwrap();
    Series::try_new(
        schema,
        metric,
        time,
        SeriesFields::try_from_vec(fields).unwrap(),
    )
    .unwrap()
}

fn floats(samples: &[Option<f64>]) -> Samples {
    Samples::from_float(Float64Array::from(samples.to_vec()))
}

/// The `(start, len)` of every run of a mapped result, in grid order.
fn run_ranges(result: &Series) -> Vec<(usize, usize)> {
    if result.time.grid().is_none() {
        panic!("lost grid axis: {:?}", result.time);
    }
    result
        .time
        .runs()
        .map(|run| (run.position, run.len))
        .collect()
}

/// The `(start, len)` of one run together with the field-`field` values it carries.
type RunFloats = Vec<((usize, usize), Vec<Option<f64>>)>;

/// The field-`field` values of `result`, one entry per run, with the run's absolute start.
fn run_floats(result: &Series, field: usize) -> RunFloats {
    let samples = &result.fields.as_slice()[field];
    result
        .time
        .runs()
        .map(|run| {
            let values = (run.row..run.row + run.len)
                .map(|row| match samples.sample(row) {
                    SampleRef::Float(value) => Some(value),
                    SampleRef::Missing => None,
                    _ => panic!("unexpected histogram"),
                })
                .collect();
            ((run.position, run.len), values)
        })
        .collect()
}

/// The `(start, len)` of a single-run result's grid range.
fn span_of(result: &Series) -> (usize, usize) {
    let range = result
        .time
        .as_grid_range()
        .unwrap_or_else(|| panic!("expected one run, got {:?}", result.time));
    (range.start(), range.len())
}

/// The one series a mapping of one input produces, or a panic naming the case.
fn mapped(result: Option<Series>) -> Series {
    result.expect("the mapping retained a row")
}

fn assert_floats(actual: &Samples, expected: &[Option<f64>]) {
    assert_eq!(actual.len(), expected.len());
    for (index, (actual, expected)) in actual.iter().zip(expected).enumerate() {
        match (actual, expected) {
            (SampleRef::Missing, None) => {}
            (SampleRef::Float(actual), Some(expected)) if expected.is_nan() => {
                assert!(actual.is_nan(), "sample {index}: {actual} is not NaN");
            }
            (SampleRef::Float(actual), Some(expected)) => {
                assert_eq!(actual.to_bits(), expected.to_bits(), "sample {index}");
            }
            _ => panic!("unexpected sample kind at {index}"),
        }
    }
}

#[test]
fn math_preserves_missing_and_uses_ieee_float_semantics() {
    // Boundaries: negative values, signed zero, infinities, ordinary NaN and Missing.
    let schema = schema(&["value"]);
    let input = series(
        &schema,
        3,
        vec![floats(&[
            Some(-2.5),
            Some(-0.5),
            Some(-0.0),
            Some(0.0),
            Some(4.0),
            Some(f64::INFINITY),
            Some(f64::NEG_INFINITY),
            Some(f64::NAN),
            None,
        ])],
    );
    let cases = [
        (
            MathOp::Abs,
            [
                2.5,
                0.5,
                0.0,
                0.0,
                4.0,
                f64::INFINITY,
                f64::INFINITY,
                f64::NAN,
            ],
        ),
        (
            MathOp::Ceil,
            [
                -2.0,
                -0.0,
                -0.0,
                0.0,
                4.0,
                f64::INFINITY,
                f64::NEG_INFINITY,
                f64::NAN,
            ],
        ),
        (
            MathOp::Floor,
            [
                -3.0,
                -1.0,
                -0.0,
                0.0,
                4.0,
                f64::INFINITY,
                f64::NEG_INFINITY,
                f64::NAN,
            ],
        ),
        (
            MathOp::Sqrt,
            [
                f64::NAN,
                f64::NAN,
                -0.0,
                0.0,
                2.0,
                f64::INFINITY,
                f64::NAN,
                f64::NAN,
            ],
        ),
        (
            MathOp::Round { nearest: 1.0 },
            [
                -2.0,
                0.0,
                0.0,
                0.0,
                4.0,
                f64::INFINITY,
                f64::NEG_INFINITY,
                f64::NAN,
            ],
        ),
    ];
    for (op, expected) in cases {
        let output = map_math(&schema, &input, op).unwrap().unwrap();
        let expected = expected
            .into_iter()
            .map(Some)
            .chain([None])
            .collect::<Vec<_>>();
        assert_floats(output.fields.get(0).unwrap(), &expected);
    }
}

#[test]
fn short_multifield_slices_keep_absolute_grid_and_labels() {
    let schema = schema(&["left", "right"]);
    let first = floats(&[Some(99.0), Some(-1.2), None, Some(-3.2), Some(99.0)]);
    let second = floats(&[Some(99.0), Some(4.8), Some(-0.0), None, Some(99.0)]);
    let fields = vec![
        Samples::try_from_chunks(vec![first.slice(1, 2).unwrap(), first.slice(3, 1).unwrap()])
            .unwrap(),
        Samples::try_from_chunks(vec![
            second.slice(1, 1).unwrap(),
            second.slice(2, 2).unwrap(),
        ])
        .unwrap(),
    ];
    let input = series(&schema, 7, fields);
    let output = map_math(&schema, &input, MathOp::Floor).unwrap().unwrap();
    assert_eq!(span_of(&output), (7, 3));
    let grid = output
        .time
        .grid()
        .unwrap_or_else(|| panic!("lost grid axis: {:?}", output.time));
    assert!(Arc::ptr_eq(grid, schema.eval_grid.as_ref().unwrap()));
    assert_eq!(output.time.timestamp(0), Some(4500));
    assert_eq!(output.time.timestamp(2), Some(5500));
    // Prometheus drops the name; main keeps it because its HTTP adapter follows Call arguments.
    assert_eq!(output.metric.name(), None);
    assert_eq!(output.metric.tags(), &input.metric.tags()[1..]);
    assert_eq!(input.metric.name(), Some("requests"));
    assert_floats(
        input.fields.get(0).unwrap(),
        &[Some(-1.2), None, Some(-3.2)],
    );
    for (field, lengths) in output.fields.iter().zip([[2, 1], [1, 2]]) {
        assert_eq!(
            field
                .segments()
                .iter()
                .map(Samples::len)
                .collect::<Vec<_>>(),
            lengths
        );
    }
    drop(input);
    drop(schema);
    drop(first);
    drop(second);
    assert_floats(
        output.fields.get(0).unwrap(),
        &[Some(-2.0), None, Some(-4.0)],
    );
    assert_floats(
        output.fields.get(1).unwrap(),
        &[Some(4.0), Some(-0.0), None],
    );
}

#[test]
fn empty_and_all_missing_ranges_are_not_expanded() {
    let schema = schema(&["value"]);
    // Empty at grid end, one missing point, and a longer all-missing range.
    for (start, len) in [(64, 0), (9, 1), (2, 4)] {
        let input = series(&schema, start, vec![floats(&vec![None; len])]);
        for op in [
            MathOp::Abs,
            MathOp::Ceil,
            MathOp::Floor,
            MathOp::Sqrt,
            MathOp::Round { nearest: 0.0 },
        ] {
            let output = map_math(&schema, &input, op).unwrap().unwrap();
            assert_eq!(span_of(&output), (start, len));
            assert_floats(output.fields.get(0).unwrap(), &vec![None; len]);
        }
    }
}

#[test]
fn evaluated_missingness_depends_on_validity_not_nan_payloads() {
    let schema = schema(&["value"]);
    let stale = f64::from_bits(PROMETHEUS_STALE_NAN_BITS);
    let ordinary_nan = f64::from_bits(0x7ff8_0000_0000_0042);
    let input = series(
        &schema,
        1,
        vec![Samples::from_float(Float64Array::new(
            vec![stale, ordinary_nan, -1.0].into(),
            Some(NullBuffer::from(vec![false, true, true])),
        ))],
    );
    let output = map_math(&schema, &input, MathOp::Abs).unwrap().unwrap();
    assert_floats(
        output.fields.get(0).unwrap(),
        &[None, Some(ordinary_nan), Some(1.0)],
    );
    let SampleRef::Float(actual_nan) = output.fields.get(0).unwrap().sample(1) else {
        panic!("lost NaN")
    };
    assert_eq!(actual_nan.to_bits(), ordinary_nan.to_bits());

    // Removing the sign of this ordinary NaN produces the reserved raw stale bits. A later Map
    // must not reinterpret that computed value as a missing sample or reject the evaluated input.
    let negative_nan = f64::from_bits(PROMETHEUS_STALE_NAN_BITS | (1_u64 << 63));
    let input = series(&schema, 1, vec![floats(&[Some(negative_nan)])]);
    let absolute = map_math(&schema, &input, MathOp::Abs).unwrap().unwrap();
    let SampleRef::Float(computed_nan) = absolute.fields.get(0).unwrap().sample(0) else {
        panic!("lost computed NaN")
    };
    assert_eq!(computed_nan.to_bits(), PROMETHEUS_STALE_NAN_BITS);
    let rounded = map_math(&schema, &absolute, MathOp::Ceil).unwrap().unwrap();
    assert_floats(rounded.fields.get(0).unwrap(), &[Some(f64::NAN)]);
}

fn histogram_batch() -> Arc<HistogramBatch> {
    let empty_side = BucketSideView {
        span_offsets: &[],
        span_lengths: &[],
        buckets: &[],
    };
    let mut builder = HistogramBatchBuilder::new();
    builder
        .push(HistogramView {
            schema: 1,
            zero_threshold: 0.01,
            sum: 0.0,
            count: 1.0,
            zero_count: 1.0,
            reset_hint: CounterResetHint::Unknown,
            start_timestamp: None,
            custom_values: &[],
            positive: empty_side,
            negative: empty_side,
        })
        .unwrap();
    builder.finish().unwrap()
}

#[test]
fn histogram_samples_are_skipped_and_float_samples_mapped() {
    let batch = histogram_batch();
    let histogram = Samples::try_from_histogram(UInt32Array::from(vec![0]), batch.clone()).unwrap();
    let mixed = Samples::try_from_mixed(
        Float64Array::from(vec![Some(-1.0), None]),
        HistogramSamples::try_new(UInt32Array::from(vec![None, Some(0)]), batch.clone()).unwrap(),
    )
    .unwrap();
    let null_histogram = Samples::try_from_histogram(UInt32Array::from(vec![None]), batch).unwrap();
    let chunks = Samples::try_from_chunks(vec![floats(&[Some(-1.0)]), histogram.clone()]).unwrap();
    let two_fields = schema(&["float", "histograms"]);
    // Prometheus' math functions process only float samples: each histogram is a point without a
    // result, and the floats beside it, in its field or the other, are mapped as usual.
    for (samples, expected) in [
        (histogram.clone(), vec![None]),
        (mixed, vec![Some(1.0), None]),
        (null_histogram, vec![None]),
        (chunks, vec![Some(1.0), None]),
    ] {
        let len = samples.len();
        let input = series(
            &two_fields,
            2,
            vec![floats(&vec![Some(-2.0); len]), samples],
        );
        let output = map_math(&two_fields, &input, MathOp::Abs).unwrap().unwrap();
        assert_eq!(
            run_floats(&output, 0),
            vec![((2, len), vec![Some(2.0); len])]
        );
        assert_eq!(run_floats(&output, 1), vec![((2, len), expected)]);
        assert!(
            map_math(&two_fields, &input, MathOp::Clamp { min: 2.0, max: 1.0 })
                .unwrap()
                .is_none()
        );
    }
    let only_histograms = schema(&["h"]);
    let input = series(&only_histograms, 2, vec![histogram]);
    assert!(
        map_math(&only_histograms, &input, MathOp::Abs)
            .unwrap()
            .is_none()
    );
}

#[test]
fn raw_time_axes_are_not_treated_as_evaluated_grids() {
    let mut schema = schema(&["value"]);
    let input = series(&schema, 2, vec![floats(&[Some(-1.0), Some(2.0)])]);
    schema.eval_grid = None;
    for time in [
        TimeAxis::try_new(vec![2000, 2500].into()).unwrap(),
        TimeAxis::try_from_chunks(vec![vec![2000].into(), vec![2500].into()]).unwrap(),
    ] {
        let raw =
            Series::try_new(&schema, input.metric.clone(), time, input.fields.clone()).unwrap();
        assert!(
            matches!(map_math(&schema, &raw, MathOp::Abs), Err(DataFusionError::Execution(reason)) if reason.contains("grid"))
        );
    }
}

#[test]
fn mismatched_schema_and_mutated_field_lengths_return_typed_errors() {
    let schema = schema(&["value"]);
    let mut input = series(&schema, 2, vec![floats(&[Some(-1.0), Some(2.0)])]);
    let mut other_grid = schema.clone();
    other_grid.eval_grid = Some(Arc::new(
        EvalGrid::try_new(GridSpec::try_new(0, 500, 64).unwrap()).unwrap(),
    ));
    assert!(
        matches!(map_math(&other_grid, &input, MathOp::Abs), Err(DataFusionError::External(error)) if error.is::<datatypes::error::Error>())
    );
    input.fields = SeriesFields::one(floats(&[Some(-1.0)]));
    assert!(
        matches!(map_math(&schema, &input, MathOp::Abs), Err(DataFusionError::External(error)) if error.is::<datatypes::error::Error>())
    );
}

fn ordinary_math(op: MathOp, input: Float64Array) -> Float64Array {
    // Calibration against main's UDFs, whose values agree with Prometheus for these functions;
    // the Prometheus engine's own results are checked in `prometheus`.
    let number_rows = input.len();
    let args = vec![ColumnarValue::Array(Arc::new(input))];
    let udf = match op {
        MathOp::Abs => math::abs(),
        MathOp::Ceil => math::ceil(),
        MathOp::Floor => math::floor(),
        MathOp::Sqrt => Arc::new(IeeeSqrt::scalar_udf()),
        _ => unreachable!("main agrees with Prometheus only for abs, ceil, floor and sqrt"),
    };
    let arg_fields = args
        .iter()
        .map(|arg| Arc::new(Field::new("value", arg.data_type(), true)))
        .collect();
    let output = udf
        .invoke_with_args(ScalarFunctionArgs {
            args,
            arg_fields,
            number_rows,
            return_field: Arc::new(Field::new("output", DataType::Float64, true)),
            config_options: Arc::new(ConfigOptions::default()),
        })
        .unwrap();
    let ColumnarValue::Array(output) = output else {
        panic!("expected array")
    };
    output.as_primitive::<Float64Type>().clone()
}

fn float_boundary_samples() -> Float64Array {
    let mut samples = vec![
        Some(-2.5),
        Some((-0.5_f64).next_down()),
        Some(-0.5),
        Some((-0.5_f64).next_up()),
        Some(0.5_f64.next_down()),
        Some(0.5),
        Some(0.5_f64.next_up()),
        Some(2.5),
        Some(123.456),
    ];
    // Both signs, every exponent, and mantissa boundaries cover zeros, subnormals, normal
    // magnitudes, infinities, and signaling/quiet NaNs without a random seed or new dependency.
    for exponent in 0..=0x7ff_u64 {
        for mantissa in [0, 1, 1 << 51, (1 << 52) - 1] {
            for sign in [0, 1_u64 << 63] {
                samples.push(Some(f64::from_bits(sign | (exponent << 52) | mantissa)));
            }
        }
        samples.push(None);
    }
    Float64Array::from(samples)
}

#[test]
fn math_matches_main_udfs_across_float_boundaries() {
    let input = float_boundary_samples();
    let mut schema = schema(&["dense", "chunked"]);
    let grid_len = u64::try_from(input.len() + 6).unwrap();
    schema.eval_grid = Some(Arc::new(
        EvalGrid::try_new(GridSpec::try_new(1000, 500, grid_len).unwrap()).unwrap(),
    ));
    let chunks = (0..input.len())
        .step_by(61)
        .map(|offset| Samples::from_float(input.slice(offset, 61.min(input.len() - offset))))
        .collect();
    let series = series(
        &schema,
        5,
        vec![
            Samples::from_float(input.clone()),
            Samples::try_from_chunks(chunks).unwrap(),
        ],
    );
    // Round shares its calculation with the UDF; the Prometheus fixtures check it instead.
    let cases = [MathOp::Abs, MathOp::Ceil, MathOp::Floor, MathOp::Sqrt];
    for op in cases {
        let output = map_math(&schema, &series, op).unwrap().unwrap();
        let expected = ordinary_math(op, input.clone()).iter().collect::<Vec<_>>();
        for field in output.fields.iter() {
            assert_floats(field, &expected);
        }
        assert_eq!(output.metric.name(), None);
        assert_eq!(output.metric.tags(), &series.metric.tags()[1..]);
        assert_eq!(span_of(&output), (5, input.len()));
    }
}

fn labels(name: Option<&str>, tags: &[(&str, &str)]) -> SeriesLabels {
    SeriesLabels::try_new(
        name.map(Arc::from),
        tags.iter()
            .map(|(name, value)| Label {
                name: Arc::from(*name),
                value: Arc::from(*value),
            })
            .collect(),
    )
    .unwrap()
}

#[test]
fn drop_metric_name_shares_clean_tags_and_mutation_is_isolated() {
    let expected = labels(None, &[("__other__", "kept"), ("host", "a"), ("job", "db")]);
    for name in [None, Some(""), Some("cpu")] {
        let input = labels(name, &[("job", "db"), ("__other__", "kept"), ("host", "a")]);
        let before = input.clone();
        let mut output = drop_metric_name(&input).unwrap();
        assert_eq!(output, expected);
        assert_eq!(output.name(), None);
        assert_eq!(
            output
                .tags()
                .iter()
                .map(|tag| (tag.name.as_ref(), tag.value.as_ref()))
                .collect::<Vec<_>>(),
            [("__other__", "kept"), ("host", "a"), ("job", "db")]
        );
        assert_eq!(input.name(), name);
        assert_eq!(input.tags(), expected.tags());
        assert_eq!(input, before);
        assert!(std::ptr::eq(input.tags().as_ptr(), output.tags().as_ptr()));

        output.set("host", "b".into()).unwrap();
        assert_eq!(output.get("host"), Some("b"));
        assert_eq!(input.get("host"), Some("a"));
        assert_eq!(input, before);
        assert!(!std::ptr::eq(input.tags().as_ptr(), output.tags().as_ptr()));
    }

    for name in [None, Some(""), Some("cpu")] {
        let input = labels(name, &[]);
        let output = drop_metric_name(&input).unwrap();
        assert_eq!(output, labels(None, &[]));
        assert_eq!(input.name(), name);
        assert!(input.tags().is_empty());
    }
}

#[test]
fn drop_metric_name_filters_rejected_tags_like_rebuild_labels() {
    type Tags<'a> = &'a [(&'a str, &'a str)];

    let cases: &[(Tags<'_>, Tags<'_>)] = &[
        (
            &[("a", ""), ("b", "2"), ("c", "3")],
            &[("b", "2"), ("c", "3")],
        ),
        (
            &[("a", "1"), ("b", ""), ("c", "3")],
            &[("a", "1"), ("c", "3")],
        ),
        (
            &[("a", "1"), ("b", "2"), ("c", "")],
            &[("a", "1"), ("b", "2")],
        ),
        (
            &[
                ("__other__", "kept"),
                ("__type__", "gauge"),
                ("__unit__", "seconds"),
                ("a", ""),
                ("b", "2"),
                ("c", ""),
            ],
            &[("__other__", "kept"), ("b", "2")],
        ),
        (
            &[("__type__", "gauge"), ("__unit__", "seconds"), ("a", "")],
            &[],
        ),
    ];
    for &(tags, expected_tags) in cases {
        let input = labels(Some("cpu"), tags);
        let before = input.clone();
        let output = drop_metric_name(&input).unwrap();
        let reference = rebuild_labels(&input, None, |name| {
            !matches!(name, "__type__" | "__unit__")
        })
        .unwrap();
        assert_eq!(output, reference, "{tags:?}");
        assert_eq!(output, labels(None, expected_tags), "{tags:?}");
        assert_eq!(input, before, "{tags:?}");
    }
}

#[test]
fn drop_metric_name_converges_names_and_metadata() {
    let a = labels(
        Some("cpu"),
        &[
            ("host", "a"),
            ("__type__", "counter"),
            ("__unit__", "seconds"),
            ("zone", ""),
        ],
    );
    let b = labels(
        Some("memory"),
        &[("host", "a"), ("__type__", "gauge"), ("__unit__", "bytes")],
    );
    let clean = labels(None, &[("host", "a")]);
    assert_eq!(drop_metric_name(&a).unwrap(), clean);
    assert_eq!(drop_metric_name(&b).unwrap(), clean);
    assert_eq!(drop_metric_name(&clean).unwrap(), clean);
}

#[test]
fn math_drops_reserved_metadata_and_empty_labels_with_the_name() {
    let schema = schema(&["value"]);
    let mut input = series(&schema, 0, vec![floats(&[Some(-1.0)])]);
    for label in ["__type__", "__unit__", "__other__"] {
        input.metric.set(label, "x".into()).unwrap();
    }
    let output = map_math(&schema, &input, MathOp::Abs).unwrap().unwrap();
    let names = output
        .metric
        .tags()
        .iter()
        .map(|label| label.name.as_ref())
        .collect::<Vec<_>>();
    assert_eq!(output.metric.name(), None);
    assert_eq!(names, ["__other__", "host"]);
}

/// Time-varying scalars pair by absolute position; a point either one lacks has no result. Not
/// reachable from a compiled tree, whose scalars cover the whole grid.
#[test]
fn rebuild_labels_reuses_clean_labels() {
    type Tags<'a> = &'a [(&'a str, &'a str)];
    // metric name, input labels, expected name, expected labels
    let cases: &[(Option<&str>, Tags<'_>, Option<&str>, Tags<'_>)] = &[
        // No empty value: nothing to drop.
        (Some("cpu"), &[("host", "a")], Some("cpu"), &[("host", "a")]),
        (None, &[("host", "a")], None, &[("host", "a")]),
        // Only the empty metric name goes; the labels are still reused.
        (Some(""), &[("host", "a")], None, &[("host", "a")]),
        (Some("cpu"), &[], Some("cpu"), &[]),
        // One empty value, several, and all of them.
        (
            Some("cpu"),
            &[("empty", ""), ("host", "a")],
            Some("cpu"),
            &[("host", "a")],
        ),
        (
            Some("cpu"),
            &[("a", ""), ("b", ""), ("c", "3")],
            Some("cpu"),
            &[("c", "3")],
        ),
        (Some("cpu"), &[("a", "")], Some("cpu"), &[]),
        (Some(""), &[("a", "")], None, &[]),
    ];
    for &(name, tags, expected_name, expected_tags) in cases {
        let input = labels(name, tags);
        let before = input.clone();
        let name_to_keep = input.name().filter(|name| !name.is_empty()).map(Arc::from);
        let output = rebuild_labels(&input, name_to_keep, |_| true).unwrap();
        // The pre-early-return rebuild, as the reference for both branches.
        let reference = SeriesLabels::try_new(
            input.name().filter(|name| !name.is_empty()).map(Arc::from),
            input
                .tags()
                .iter()
                .filter(|label| !label.value.is_empty())
                .cloned()
                .collect(),
        )
        .unwrap();

        assert_eq!(output, reference, "{tags:?}");
        assert_eq!(output.name(), expected_name, "{tags:?}");
        assert_eq!(output.tags().len(), expected_tags.len(), "{tags:?}");
        for (got, want) in output.tags().iter().zip(expected_tags) {
            assert_eq!(
                (got.name.as_ref(), got.value.as_ref()),
                *want,
                "{name:?} {tags:?}"
            );
        }
        assert_eq!(input, before, "{tags:?}");

        let drops_tag = tags.iter().any(|(_, value)| value.is_empty());
        if !drops_tag {
            assert_eq!(output.tags(), input.tags(), "{tags:?}");
            assert!(
                std::ptr::eq(input.tags().as_ptr(), output.tags().as_ptr()),
                "clean labels must stay shared instead of being rebuilt: {tags:?}"
            );
        }
        if !drops_tag && output.name() == input.name() {
            assert_eq!(output, input, "{tags:?}");
        }
    }
}

/// Time-varying scalars pair by absolute position; a point either one lacks has no result.
///
/// `max_of(a, b)` and `min_of(a, b)` are functions of two scalars, so the compiler binds the call's
/// first operand as the map's input and the second as its one parameter: this is that kernel, with
/// two scalars that overlap in three positions, against the values it has to answer there. The
/// fixture is not reachable from a compiled tree -- every scalar a tree produces covers its whole
/// grid -- so what is pinned here is the kernel's own pairing rather than a query's shape.
#[test]
fn scalar_functions_pair_scalars_by_position() {
    let schema = Arc::new(schema(&["scalar"]));
    let scalar = |start: usize, values: &[Option<f64>]| {
        Series::try_new(
            &schema,
            SeriesLabels::try_new(None, Vec::new()).unwrap(),
            TimeAxis::Grid(
                GridRange::try_new(schema.eval_grid.clone().unwrap(), start, values.len()).unwrap(),
            ),
            SeriesFields::try_from_vec(vec![floats(values)]).unwrap(),
        )
        .unwrap()
    };
    let left = scalar(2, &[Some(1.0), Some(5.0), None, Some(-0.0)]);
    let right = scalar(3, &[Some(2.0), Some(7.0), Some(0.0), Some(9.0)]);
    // A position only one side carries, or one whose sample is missing, has no result, so `max_of`
    // answers at 3 (5 against 2) and at 5 (-0 against +0) and nowhere else.
    let result =
        map_math_with_parameters(&schema, &left, ParameterizedMath::MaxOf { other: &right })
            .unwrap()
            .unwrap();
    assert_eq!(
        run_floats(&result, 0),
        vec![((3, 1), vec![Some(5.0)]), ((5, 1), vec![Some(0.0)])]
    );
    assert!(
        run_floats(&result, 0)[1].1[0].unwrap().is_sign_positive(),
        "max_of(-0, +0) is +0"
    );
}
