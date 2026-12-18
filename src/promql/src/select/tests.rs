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

use std::collections::BTreeMap;
use std::sync::Arc;

use datafusion::arrow::array::{Array, Float64Array};
use datafusion::error::DataFusionError;
use datatypes::series::SeriesLabels;
use datatypes::series::samples::{
    DenseSamplesRef, SampleRef, Samples, Series, SeriesFields, SeriesSchema,
};
use datatypes::series::time::{EvalGrid, GridRange, GridSpec, TimeAxis};

use super::{
    GroupKey, Grouping, LabelMatcher, MatchOp, SortOrder, absent, absent_labels, calls, group_key,
    limit_ratio, limitk, natural_less, sample_offset, scalar, sort_instant, topk, topk_at,
};
use crate::golden::{fold_pieces, parse_metric as metric};
use crate::grid_series::reference::{
    Dense, Labels, OwnedHistogram, Points, assert_pieces_eq, assert_result_eq, field_schema,
    labels_of, metric_of, piece_ranges, run_ranges, series_of, sparse_series, vector_golden_cases,
};
use crate::grid_series::{GridSample, GridSeriesBuilder};
use crate::histogram_eval::float_histogram::{FloatHistogram, copies};

fn schema(points: u64, fields: usize) -> Arc<SeriesSchema> {
    let grid = GridSpec::try_new(100_000, 10_000, points).unwrap();
    field_schema(fields, &Arc::new(EvalGrid::try_new(grid).unwrap()))
}

/// The `dense` matrix as one trimmed series with holes as nulls, `None` when every row is missing.
fn build(schema: &SeriesSchema, metric: SeriesLabels, dense: &Dense) -> Option<Series> {
    let start = dense
        .iter()
        .position(|row| row.iter().any(Option::is_some))?;
    let end = dense
        .iter()
        .rposition(|row| row.iter().any(Option::is_some))?
        + 1;
    let rows = &dense[start..end];
    let fields = (0..schema.fields.len())
        .map(|field| {
            let values: Float64Array = rows.iter().map(|row| row[field]).collect();
            Samples::from_float(values)
        })
        .collect::<Vec<_>>();
    let time = GridRange::try_new(schema.eval_grid.clone().unwrap(), start, rows.len()).unwrap();
    Some(
        Series::try_new(
            schema,
            metric,
            TimeAxis::Grid(time),
            SeriesFields::try_from_vec(fields).unwrap(),
        )
        .unwrap(),
    )
}

fn names(list: &str) -> Vec<Arc<str>> {
    list.split(',')
        .filter(|name| *name != "-")
        .map(Arc::from)
        .collect()
}

/// `topk`/`bottomk`, `scalar` and `absent` evaluated by the Prometheus v3.15.0 engine; see the
/// header of `prometheus_cases.txt`.
#[test]
fn select_operators_match_prometheus() {
    let checked = check_cases(
        include_str!("prometheus_cases.txt"),
        |_| false,
        |spec, schema, series| match spec[0] {
            "topk" => {
                let k: f64 = spec[2].parse().unwrap();
                topk(
                    k,
                    spec[1] == "topk",
                    &grouping(spec[3], spec[4]),
                    schema,
                    series,
                )
            }
            "scalar" => Ok(vec![scalar(schema, series).unwrap()]),
            "absent" => {
                let matchers: Vec<LabelMatcher> = spec
                    .get(1)
                    .filter(|matchers| **matchers != "-")
                    .map(|matchers| {
                        matchers
                            .split(',')
                            .map(|matcher| {
                                let (name, op, value) = match matcher.split_once("!=") {
                                    Some((name, value)) => (name, MatchOp::NotEqual, value),
                                    None => {
                                        let (name, value) = matcher.split_once('=').unwrap();
                                        (name, MatchOp::Equal, value)
                                    }
                                };
                                let value = value.trim_matches('"');
                                LabelMatcher {
                                    name: Arc::from(name),
                                    op,
                                    value: Arc::from(value),
                                    matches_empty: (op == MatchOp::Equal) == value.is_empty(),
                                }
                            })
                            .collect()
                    })
                    .unwrap_or_default();
                let selected: Vec<Series> = series
                    .iter()
                    .filter(|item| {
                        matchers.iter().all(|matcher| {
                            let value = item.metric.get(&matcher.name).unwrap_or("");
                            (value == &*matcher.value) == (matcher.op == MatchOp::Equal)
                        })
                    })
                    .cloned()
                    .collect();
                Ok(absent(schema, &selected, absent_labels(&matchers).unwrap())
                    .unwrap()
                    .into_iter()
                    .collect())
            }
            other => panic!("unknown case {other}"),
        },
    );
    assert!(checked > 200, "{checked} result series checked");
}

/// `limitk` and `limit_ratio` evaluated by the Prometheus v3.15.0 engine; see the header of
/// `limit_cases.txt`.
#[test]
fn limit_operators_match_prometheus() {
    let checked = check_cases(
        include_str!("limit_cases.txt"),
        |spec| spec[1] == "limitk",
        |spec, schema, series| {
            let param: f64 = spec[2].parse().unwrap();
            match spec[1] {
                "limitk" => limitk(param, &grouping(spec[3], spec[4]), schema, series),
                _ => limit_ratio(param, schema, series),
            }
        },
    );
    assert!(checked > 200, "{checked} result series checked");
}

/// The labels of the fixtures are short; these need the long length prefix of `stringlabels`.
/// Prometheus' offsets were computed with promql-compat `cmd/narthex-golden-labelhash`.
#[test]
fn sample_offset_hashes_labels_like_prometheus() {
    let cases = [
        ("__name__=a,job=x".to_string(), 0x3fe1c2f8b3f15aa8),
        (
            format!("__name__=a,long={}", "v".repeat(300)),
            0x3fca51ed01e04434,
        ),
        (
            format!(
                "__name__=a,{}={},zone={}",
                "n".repeat(254),
                "v".repeat(255),
                "z".repeat(70000)
            ),
            0x3fc3bf72b8300ba3,
        ),
        // A Prometheus label set has no empty value, so an empty label is no label.
        ("__name__=a,empty=,job=x".to_string(), 0x3fe1c2f8b3f15aa8),
    ];
    for (labels, offset) in cases {
        assert_eq!(sample_offset(&metric(&labels)).to_bits(), offset);
    }
}

/// `limitk` keeps the members its label hash ranks first, so reversing the order the input arrives
/// in keeps the same ones: the members are a function of the label sets, not of their position.
#[test]
fn limitk_keeps_the_same_members_whatever_the_input_order() {
    let (schema, series) = instant(&[
        ("__name__=req,host=h0", Some(1.0)),
        ("__name__=req,host=h1", Some(1.0)),
        ("__name__=req,host=h2", Some(1.0)),
        ("__name__=req,host=h3", Some(1.0)),
        ("__name__=req,host=h4", Some(1.0)),
        ("__name__=req,host=h5", Some(1.0)),
    ]);
    let forward = limitk(2.0, &Grouping::By(Vec::new()), &schema, &series).unwrap();
    let mut reversed = series.clone();
    reversed.reverse();
    let backward = limitk(2.0, &Grouping::By(Vec::new()), &schema, &reversed).unwrap();

    assert_eq!(forward.len(), 2, "`limitk` keeps `k` members");
    assert_eq!(
        rendered(&forward),
        rendered(&backward),
        "the arrival order decided the members"
    );

    // `limit_ratio`'s hash over `u64::MAX` is non-negative, so the bits order it like the offsets.
    let mut by_hash: Vec<(u64, String)> = series
        .iter()
        .map(|item| (sample_offset(&item.metric).to_bits(), render(&item.metric)))
        .collect();
    by_hash.sort();
    let mut expected: Vec<String> = by_hash
        .into_iter()
        .take(2)
        .map(|(_, labels)| labels)
        .collect();
    expected.sort();
    let mut kept = rendered(&forward);
    kept.sort();
    assert_eq!(kept, expected, "the members are not the label hash's first");
}

/// `limit_ratio` keeps every field of a kept series, histograms included.
#[test]
fn limit_operators_keep_histogram_samples() {
    let histogram =
        OwnedHistogram::parse("0/0/0/3ff0000000000000/3ff0000000000000/0/1_1/3ff0000000000000///");
    let sample = || {
        GridSample::Histogram(Box::new(
            FloatHistogram::try_from_view(&histogram.view()).unwrap(),
        ))
    };
    let kinds = |series: &Series, field: usize| -> Vec<(usize, &str)> {
        let samples = &series.fields.as_slice()[field];
        series
            .time
            .positions()
            .map(|(point, row)| {
                let kind = match samples.sample(row) {
                    SampleRef::Missing => "missing",
                    SampleRef::Float(_) => "float",
                    SampleRef::Histogram(_) => "histogram",
                };
                (point, kind)
            })
            .collect()
    };

    let two_fields = schema(3, 2);
    let mut builder = GridSeriesBuilder::try_new(two_fields.clone()).unwrap();
    builder
        .push_samples(0, &[Some(GridSample::Float(1.0)), Some(sample())])
        .unwrap();
    builder.push_samples(2, &[None, Some(sample())]).unwrap();
    let series = builder.finish(metric("__name__=a")).unwrap().unwrap();
    let kept = limit_ratio(1.0, &two_fields, std::slice::from_ref(&series)).unwrap();
    assert_eq!(kept.len(), 1);
    assert_eq!(kinds(&kept[0], 0), [(0, "float"), (2, "missing")]);
    assert_eq!(kinds(&kept[0], 1), [(0, "histogram"), (2, "histogram")]);

    let one_field = schema(3, 1);
    let mut builder = GridSeriesBuilder::try_new(one_field.clone()).unwrap();
    builder.push_samples(1, &[Some(sample())]).unwrap();
    let series = builder.finish(metric("__name__=a")).unwrap().unwrap();
    let kept = limitk(1.0, &Grouping::By(Vec::new()), &one_field, &[series]).unwrap();
    assert_eq!(kept.len(), 1);
    assert_eq!(kinds(&kept[0], 0), [(1, "histogram")]);
}

#[test]
fn topk_skips_histogram_samples() {
    let histogram =
        OwnedHistogram::parse("0/0/0/3ff0000000000000/3ff0000000000000/0/1_1/3ff0000000000000///");
    let schema = schema(1, 1);
    let mut builder = GridSeriesBuilder::try_new(schema.clone()).unwrap();
    builder
        .push_samples(
            0,
            &[Some(GridSample::Histogram(Box::new(
                FloatHistogram::try_from_view(&histogram.view()).unwrap(),
            )))],
        )
        .unwrap();
    let series = vec![
        builder.finish(metric("__name__=a")).unwrap().unwrap(),
        build(&schema, metric("__name__=b"), &vec![vec![Some(1.0)]]).unwrap(),
    ];
    let kept = topk(1.0, true, &Grouping::By(Vec::new()), &schema, &series).unwrap();
    assert_eq!(kept.len(), 1);
    assert_eq!(kept[0].metric.name(), Some("b"));
}

/// Prometheus' `filterFloats` drops histograms before `sort`, not before `sort_by_label`.
#[test]
fn sort_drops_histogram_samples() {
    let histogram =
        OwnedHistogram::parse("0/0/0/3ff0000000000000/3ff0000000000000/0/1_1/3ff0000000000000///");
    let mixed = |schema: &Arc<SeriesSchema>, name: &str| {
        let mut builder = GridSeriesBuilder::try_new(schema.clone()).unwrap();
        builder
            .push_samples(
                0,
                &[Some(GridSample::Histogram(Box::new(
                    FloatHistogram::try_from_view(&histogram.view()).unwrap(),
                )))],
            )
            .unwrap();
        if schema.eval_grid.as_ref().unwrap().spec().len > 1 {
            builder
                .push_samples(1, &[Some(GridSample::Float(2.0))])
                .unwrap();
        }
        builder
            .finish(metric(&format!("__name__={name}")))
            .unwrap()
            .unwrap()
    };

    let instant = schema(1, 1);
    let series = vec![
        mixed(&instant, "h"),
        build(&instant, metric("__name__=f"), &vec![vec![Some(1.0)]]).unwrap(),
    ];
    let sorted = sort_instant(&SortOrder::Asc, &instant, series.clone()).unwrap();
    assert_eq!(sorted.len(), 1);
    assert_eq!(sorted[0].metric.name(), Some("f"));
    let by_name = sort_instant(&SortOrder::ByLabel(names("__name__")), &instant, series).unwrap();
    assert_eq!(by_name.len(), 2);

    let range = schema(2, 1);
    let sorted = sort_instant(&SortOrder::Desc, &range, vec![mixed(&range, "h")]).unwrap();
    assert_eq!(sorted.len(), 1);
    let positions: Vec<usize> = sorted[0].time.positions().map(|(point, _)| point).collect();
    assert_eq!(positions, [1]);
}

#[test]
fn scalar_ignores_histogram_samples() {
    let histogram =
        OwnedHistogram::parse("0/0/0/3ff0000000000000/3ff0000000000000/0/1_1/3ff0000000000000///");
    let schema = schema(1, 1);
    let hist = |name: &str| -> Series {
        let mut builder = GridSeriesBuilder::try_new(schema.clone()).unwrap();
        builder
            .push_samples(
                0,
                &[Some(GridSample::Histogram(Box::new(
                    FloatHistogram::try_from_view(&histogram.view()).unwrap(),
                )))],
            )
            .unwrap();
        builder
            .finish(metric(&format!("__name__={name}")))
            .unwrap()
            .unwrap()
    };
    let value = |series: &[Series]| -> f64 {
        let result = scalar(&schema, series).unwrap();
        assert_eq!(result.time.len(), 1, "a scalar exists at every point");
        match result.fields.as_slice()[0].sample(0) {
            SampleRef::Float(value) => value,
            SampleRef::Missing => panic!("scalar wrote no value at a grid point"),
            SampleRef::Histogram(_) => panic!("scalar answered with a histogram"),
        }
    };
    let first = build(&schema, metric("__name__=f"), &vec![vec![Some(1.0)]]).unwrap();
    let second = build(&schema, metric("__name__=g"), &vec![vec![Some(2.0)]]).unwrap();

    assert!(
        value(&[hist("h")]).is_nan(),
        "a histogram alone holds no float value"
    );
    assert_eq!(
        value(&[hist("h"), first.clone()]),
        1.0,
        "the float beside a histogram is the only element"
    );
    assert!(
        value(&[first, second, hist("h")]).is_nan(),
        "two floats are more than one element"
    );
}

#[test]
fn scalar_answers_one_dense_run_over_the_grid() {
    let schema = schema(3, 1);
    let series = [
        build(
            &schema,
            metric("__name__=a"),
            &vec![vec![Some(1.0)], vec![Some(2.0)], vec![None]],
        )
        .unwrap(),
        build(
            &schema,
            metric("__name__=b"),
            &vec![vec![None], vec![Some(3.0)], vec![None]],
        )
        .unwrap(),
    ];
    let result = scalar(&schema, &series).unwrap();

    assert_eq!(result.time.len(), 3, "a scalar exists at every point");
    assert!(result.time.is_contiguous(), "one run, not a run per value");
    let positions: Vec<usize> = result.time.positions().map(|(point, _)| point).collect();
    assert_eq!(positions, [0, 1, 2], "the run covers the grid");

    let samples = &result.fields.as_slice()[0];
    assert_eq!(samples.segments().len(), 1, "one dense segment, not chunks");
    match samples.dense() {
        Some(DenseSamplesRef::Float(values)) => {
            assert_eq!(values.len(), 3);
            assert_eq!(
                values.null_count(),
                0,
                "every point answers a value, a NaN where the point is undefined"
            );
            assert_eq!(values.value(0), 1.0, "the only float of the point");
            assert!(values.value(1).is_nan(), "two floats are no element");
            assert!(values.value(2).is_nan(), "no sample is no element");
        }
        _ => panic!("scalar answered with something other than a float array"),
    }
}

#[test]
fn limit_operators_keep_the_start_timestamp_of_a_selected_sample() {
    let histogram =
        OwnedHistogram::parse("0/0/0/3ff0000000000000/3ff0000000000000/0/1_1/3ff0000000000000///");
    let start = 1_500;
    let stamped = || {
        let mut read = FloatHistogram::try_from_view(&histogram.view()).unwrap();
        read.start_timestamp = Some(start);
        GridSample::Histogram(Box::new(read))
    };
    let kept = |series: &Series| -> Vec<(usize, f64, f64, Option<i64>)> {
        let samples = &series.fields.as_slice()[0];
        series
            .time
            .positions()
            .filter_map(|(point, row)| match samples.sample(row) {
                SampleRef::Histogram(view) => {
                    Some((point, view.count, view.sum, view.start_timestamp))
                }
                _ => None,
            })
            .collect()
    };
    let source = histogram.view();
    let expected = |point: usize| (point, source.count, source.sum, Some(start));

    let schema = schema(3, 1);
    let mut builder = GridSeriesBuilder::try_new(schema.clone()).unwrap();
    builder.push_samples(0, &[Some(stamped())]).unwrap();
    builder.push_samples(2, &[Some(stamped())]).unwrap();
    let series = builder.finish(metric("__name__=a")).unwrap().unwrap();

    let by_ratio = limit_ratio(1.0, &schema, std::slice::from_ref(&series)).unwrap();
    assert_eq!(by_ratio.len(), 1);
    assert_eq!(
        kept(&by_ratio[0]),
        [expected(0), expected(2)],
        "limit_ratio did not hand back the samples it selected"
    );

    let by_count = limitk(1.0, &Grouping::By(Vec::new()), &schema, &[series]).unwrap();
    assert_eq!(by_count.len(), 1);
    assert_eq!(
        kept(&by_count[0]),
        [expected(0), expected(2)],
        "limitk did not hand back the samples it selected"
    );
}

#[test]
fn limit_operators_pass_histograms_through_without_an_owned_form() {
    let histogram =
        OwnedHistogram::parse("0/0/0/3ff0000000000000/3ff0000000000000/0/1_1/3ff0000000000000///");
    let schema = schema(3, 1);
    let mut builder = GridSeriesBuilder::try_new(schema.clone()).unwrap();
    builder
        .push_refs(0, &[SampleRef::Histogram(histogram.view())])
        .unwrap();
    builder
        .push_refs(2, &[SampleRef::Histogram(histogram.view())])
        .unwrap();
    let series = builder.finish(metric("__name__=a")).unwrap().unwrap();

    copies::take_materialized();
    let by_ratio = limit_ratio(1.0, &schema, std::slice::from_ref(&series)).unwrap();
    let by_count = limitk(
        1.0,
        &Grouping::By(Vec::new()),
        &schema,
        std::slice::from_ref(&series),
    )
    .unwrap();
    assert_eq!(
        copies::take_materialized(),
        0,
        "a selection built an owned histogram of a sample it only moved"
    );

    let kept = |series: &Series| -> Vec<(usize, bool)> {
        let samples = &series.fields.as_slice()[0];
        series
            .time
            .positions()
            .map(|(point, row)| {
                (
                    point,
                    matches!(samples.sample(row), SampleRef::Histogram(_)),
                )
            })
            .collect()
    };
    for kept_series in [&by_ratio, &by_count] {
        assert_eq!(kept_series.len(), 1);
        assert_eq!(kept(&kept_series[0]), [(0, true), (2, true)]);
    }
}

#[test]
fn topk_ranks_a_point_with_a_partial_selection() {
    let schema = schema(1, 1);
    // Reverse label order, so the result cannot inherit the input order.
    let series: Vec<Series> = (0..256)
        .rev()
        .map(|index| {
            let value = if index < 16 { 10.0 } else { 1.0 };
            build(
                &schema,
                metric(&format!("__name__=s{index:03}")),
                &vec![vec![Some(value)]],
            )
            .unwrap()
        })
        .collect();

    calls::take_label_lists();
    calls::take_ranks();
    let kept = topk(8.0, true, &Grouping::By(Vec::new()), &schema, &series).unwrap();
    let lists = calls::take_label_lists();
    let comparisons = calls::take_ranks();

    let mut kept = rendered(&kept);
    kept.sort();
    assert_eq!(
        kept,
        [
            "__name__=s000",
            "__name__=s001",
            "__name__=s002",
            "__name__=s003",
            "__name__=s004",
            "__name__=s005",
            "__name__=s006",
            "__name__=s007"
        ],
    );
    assert_eq!(
        lists,
        series.len(),
        "topk rebuilt a series' label list instead of reading the one it built"
    );
    // A full sort would make O(n log n) comparisons.
    assert!(
        comparisons <= 4 * series.len(),
        "topk compared {comparisons} candidate pairs to select 8 of {}",
        series.len()
    );
}

/// The k-th value falls inside a run of ties, which must be resolved by label order rather than by
/// the order the partial selection left the group in.
#[test]
fn topk_breaks_ties_by_label_order() {
    let names: Vec<String> = (0..40)
        .map(|index| format!("__name__=s{index:02}"))
        .collect();
    // The ten series that sort first carry the top value; input in reverse label order.
    let values: Vec<(&str, Option<f64>)> = names
        .iter()
        .rev()
        .map(|name| {
            let value = if name.as_str() < "__name__=s10" {
                7.0
            } else {
                3.0
            };
            (name.as_str(), Some(value))
        })
        .collect();
    let (schema, series) = instant(&values);
    let kept = topk(3.0, true, &Grouping::By(Vec::new()), &schema, &series).unwrap();
    let mut kept = rendered(&kept);
    kept.sort();
    assert_eq!(kept, ["__name__=s00", "__name__=s01", "__name__=s02"]);

    let kept = topk(3.0, false, &Grouping::By(Vec::new()), &schema, &series).unwrap();
    let mut kept = rendered(&kept);
    kept.sort();
    assert_eq!(kept, ["__name__=s10", "__name__=s11", "__name__=s12"]);
}

/// Asserts that a single-point result holds each group's members in one run, in the order
/// `expected` gives them; which group comes first is up to the implementation.
fn assert_grouped_rank_order(result: &[Series], grouping: &Grouping, expected: &[&[&str]]) {
    let mut runs: Vec<(GroupKey, Vec<String>)> = Vec::new();
    for item in result {
        let key = group_key(&item.metric, grouping);
        match runs.last_mut() {
            Some((last, members)) if *last == key => members.push(render(&item.metric)),
            _ => runs.push((key, vec![render(&item.metric)])),
        }
    }
    for (index, (key, _)) in runs.iter().enumerate() {
        assert!(
            runs[index + 1..].iter().all(|(later, _)| later != key),
            "group {key:?} is split across the result: {:?}",
            rendered(result)
        );
    }
    assert_eq!(runs.len(), expected.len(), "{:?}", rendered(result));
    for (key, members) in runs {
        let expected = expected
            .iter()
            .find(|labels| group_key(&metric(labels[0]), grouping) == key)
            .unwrap_or_else(|| panic!("unexpected group {key:?}"));
        let expected: Vec<String> = expected.iter().map(|label| label.to_string()).collect();
        assert_eq!(members, expected, "group {key:?}");
    }
}

/// A single-point result is Prometheus' instant vector: each group's kept members in one run,
/// ranked by value. The input order is scrambled, so an unranked result cannot pass.
#[test]
fn topk_ranks_a_single_point_within_each_group() {
    let (schema, series) = instant(&[
        ("__name__=m,host=h3,job=b", Some(4.0)),
        ("__name__=m,host=h1,job=a", Some(1.0)),
        ("__name__=m,host=h6,job=b", Some(2.0)),
        ("__name__=m,host=h5,job=a", Some(7.0)),
        ("__name__=m,host=h2,job=a", Some(7.0)),
        ("__name__=m,host=h4,job=b", Some(f64::NAN)),
    ]);
    let by_job = Grouping::By(names("job"));

    // `k` covers both groups: NaN ranks last and the tied 7s keep label order.
    let kept = topk(3.0, true, &by_job, &schema, &series).unwrap();
    assert_grouped_rank_order(
        &kept,
        &by_job,
        &[
            &[
                "__name__=m,host=h2,job=a",
                "__name__=m,host=h5,job=a",
                "__name__=m,host=h1,job=a",
            ],
            &[
                "__name__=m,host=h3,job=b",
                "__name__=m,host=h6,job=b",
                "__name__=m,host=h4,job=b",
            ],
        ],
    );

    // A partial selection drops the NaN and keeps both tied 7s in label order.
    let kept = topk(2.0, true, &by_job, &schema, &series).unwrap();
    assert_grouped_rank_order(
        &kept,
        &by_job,
        &[
            &["__name__=m,host=h2,job=a", "__name__=m,host=h5,job=a"],
            &["__name__=m,host=h3,job=b", "__name__=m,host=h6,job=b"],
        ],
    );
}

#[test]
fn bottomk_ranks_a_single_point_within_each_group() {
    let (schema, series) = instant(&[
        ("__name__=m,host=h4,job=b", Some(f64::NAN)),
        ("__name__=m,host=h5,job=a", Some(7.0)),
        ("__name__=m,host=h3,job=b", Some(4.0)),
        ("__name__=m,host=h2,job=a", Some(7.0)),
        ("__name__=m,host=h6,job=b", Some(2.0)),
        ("__name__=m,host=h1,job=a", Some(1.0)),
    ]);
    let by_job = Grouping::By(names("job"));

    let kept = topk(3.0, false, &by_job, &schema, &series).unwrap();
    assert_grouped_rank_order(
        &kept,
        &by_job,
        &[
            &[
                "__name__=m,host=h1,job=a",
                "__name__=m,host=h2,job=a",
                "__name__=m,host=h5,job=a",
            ],
            &[
                "__name__=m,host=h6,job=b",
                "__name__=m,host=h3,job=b",
                "__name__=m,host=h4,job=b",
            ],
        ],
    );

    let kept = topk(2.0, false, &by_job, &schema, &series).unwrap();
    assert_grouped_rank_order(
        &kept,
        &by_job,
        &[
            &["__name__=m,host=h1,job=a", "__name__=m,host=h2,job=a"],
            &["__name__=m,host=h6,job=b", "__name__=m,host=h3,job=b"],
        ],
    );
}

/// A `k` read at the grid point ranks a single-point result at the boundary values of `k` too.
#[test]
fn topk_at_ranks_a_single_point_within_each_group() {
    let (schema, series) = instant(&[
        ("__name__=m,host=h2,job=a", Some(7.0)),
        ("__name__=m,host=h6,job=b", Some(2.0)),
        ("__name__=m,host=h3,job=b", Some(4.0)),
        ("__name__=m,host=h1,job=a", Some(1.0)),
        ("__name__=m,host=h4,job=b", Some(f64::NAN)),
        ("__name__=m,host=h5,job=a", Some(7.0)),
    ]);
    let by_job = Grouping::By(names("job"));

    // `k` above a group's size keeps the whole group, ranked.
    let kept = topk_at(|_| Ok(Some(9)), true, &by_job, &schema, &series).unwrap();
    assert_grouped_rank_order(
        &kept,
        &by_job,
        &[
            &[
                "__name__=m,host=h2,job=a",
                "__name__=m,host=h5,job=a",
                "__name__=m,host=h1,job=a",
            ],
            &[
                "__name__=m,host=h3,job=b",
                "__name__=m,host=h6,job=b",
                "__name__=m,host=h4,job=b",
            ],
        ],
    );

    let kept = topk_at(|_| Ok(Some(0)), true, &by_job, &schema, &series).unwrap();
    assert!(kept.is_empty(), "{kept:?}");
}

/// A grid of more than one point answers one series per input, as a matrix does, and keeps the
/// input order.
#[test]
fn topk_keeps_the_input_order_of_a_multi_point_result() {
    let schema = schema(3, 1);
    let series: Vec<Series> = [
        ("__name__=s0", 1.0),
        ("__name__=s1", 3.0),
        ("__name__=s2", 2.0),
    ]
    .into_iter()
    .map(|(labels, value)| build(&schema, metric(labels), &vec![vec![Some(value)]; 3]).unwrap())
    .collect();

    for top in [true, false] {
        let kept = topk(3.0, top, &Grouping::By(Vec::new()), &schema, &series).unwrap();
        assert_eq!(
            rendered(&kept),
            ["__name__=s0", "__name__=s1", "__name__=s2"],
            "top: {top}"
        );
    }
}

fn grouping(kind: &str, labels: &str) -> Grouping {
    match kind {
        "without" => Grouping::Without(names(labels)),
        "by" => Grouping::By(names(labels)),
        _ => Grouping::By(Vec::new()),
    }
}

/// Evaluates each case of a fixture with `eval` and returns how many result series matched; a
/// case with an `error` line must fail with that message. `arbitrary_selection` marks the cases
/// whose kept members the engine picks, which are matched by [`assert_same_membership`].
fn check_cases(
    text: &str,
    arbitrary_selection: impl Fn(&[&str]) -> bool,
    eval: impl Fn(&[&str], &SeriesSchema, &[Series]) -> Result<Vec<Series>, DataFusionError>,
) -> usize {
    let mut checked = 0;
    for case in vector_golden_cases(text) {
        let spec: Vec<&str> = case.spec.iter().map(String::as_str).collect();
        let schema = field_schema(1, &case.grid);
        let series: Vec<Series> = case
            .inputs
            .iter()
            .filter_map(|(labels, points)| series_of(&schema, labels, points))
            .collect();
        let case_name = spec.join(" ");

        let (actual, expected) = match (eval(&spec, &schema, &series), case.outcome) {
            (Ok(actual), Ok(expected)) => (actual, expected),
            (Err(actual), Err(expected)) => {
                assert_eq!(actual.message(), expected, "{case_name}");
                continue;
            }
            (actual, expected) => panic!("{case_name}\ngot {actual:?}, expected {expected:?}"),
        };

        let actual: BTreeMap<Labels, Series> = fold_pieces(actual)
            .into_iter()
            .map(|series| (labels_of(&series.metric), series))
            .collect();
        if arbitrary_selection(&spec) {
            let actual: BTreeMap<String, Series> = actual
                .into_values()
                .map(|series| (render(&series.metric), series))
                .collect();
            let expected: BTreeMap<String, Dense> = expected
                .iter()
                .map(|(labels, points)| {
                    let mut dense = vec![vec![None]; case.grid.spec().len as usize];
                    for (&point, &bits) in points {
                        dense[point][0] = Some(f64::from_bits(bits));
                    }
                    (render(&metric_of(labels)), dense)
                })
                .collect();
            assert_same_membership(&case_name, &spec, &case.inputs, &expected, &actual);
            checked += expected.len();
            continue;
        }
        assert_eq!(
            actual.keys().collect::<Vec<_>>(),
            expected.keys().collect::<Vec<_>>(),
            "{case_name}"
        );
        for (labels, points) in &expected {
            let mut dense = vec![vec![None]; case.grid.spec().len as usize];
            for (&point, &bits) in points {
                dense[point][0] = Some(f64::from_bits(bits));
            }
            assert_result_eq(actual.get(labels), &dense, &metric_of(labels));
            checked += 1;
        }
    }
    checked
}

/// Compares a case whose kept members the engine chooses: Prometheus leaves them to storage order,
/// so the fixture pins how many members each group holds at each point and that every kept sample
/// is one the input held, not which of them an implementation picks.
fn assert_same_membership(
    case: &str,
    spec: &[&str],
    inputs: &[(Labels, Points)],
    expected: &BTreeMap<String, Dense>,
    actual: &BTreeMap<String, Series>,
) {
    let grouping = grouping(spec[3], spec[4]);
    let mut expected_counts: BTreeMap<(GroupKey, usize), usize> = BTreeMap::new();
    for (labels, dense) in expected {
        let key = group_key(&metric(labels), &grouping);
        for (point, row) in dense.iter().enumerate() {
            if row[0].is_some() {
                *expected_counts.entry((key.clone(), point)).or_default() += 1;
            }
        }
    }
    let mut actual_counts: BTreeMap<(GroupKey, usize), usize> = BTreeMap::new();
    for (labels, series) in actual {
        let key = group_key(&metric(labels), &grouping);
        let samples = &series.fields.as_slice()[0];
        for (point, row) in series.time.positions() {
            if !matches!(samples.sample(row), SampleRef::Missing) {
                *actual_counts.entry((key.clone(), point)).or_default() += 1;
            }
        }
    }
    assert_eq!(actual_counts, expected_counts, "{case}");

    let inputs: BTreeMap<String, Dense> = inputs
        .iter()
        .map(|(labels, points)| {
            let mut dense = vec![vec![None]; points.keys().max().map_or(0, |max| max + 1)];
            for (&point, &bits) in points {
                dense[point][0] = Some(f64::from_bits(bits));
            }
            (render(&metric_of(labels)), dense)
        })
        .collect();
    for (labels, series) in actual {
        let input = inputs
            .get(labels)
            .unwrap_or_else(|| panic!("{case}: {labels} is not an input series"));
        let samples = &series.fields.as_slice()[0];
        for (point, row) in series.time.positions() {
            let SampleRef::Float(value) = samples.sample(row) else {
                continue;
            };
            let source = input[point][0].expect("a kept sample the input does not hold");
            assert_eq!(
                value.to_bits(),
                source.to_bits(),
                "{case}: {labels} at {point}"
            );
        }
    }
}

/// The fixture's label rendering: `name=value` pairs in name order, `-` when empty.
fn render(metric: &SeriesLabels) -> String {
    let mut labels: Vec<(String, String)> = metric
        .tags()
        .iter()
        .map(|tag| (tag.name.to_string(), tag.value.to_string()))
        .collect();
    if let Some(name) = metric.name() {
        labels.push(("__name__".to_string(), name.to_string()));
    }
    labels.sort();
    if labels.is_empty() {
        return "-".to_string();
    }
    labels
        .iter()
        .map(|(name, value)| format!("{name}={value}"))
        .collect::<Vec<_>>()
        .join(",")
}

fn instant(values: &[(&str, Option<f64>)]) -> (Arc<SeriesSchema>, Vec<Series>) {
    let schema = schema(1, 1);
    let series = values
        .iter()
        .map(|(labels, value)| build(&schema, metric(labels), &vec![vec![*value]]).unwrap())
        .collect();
    (schema, series)
}

fn rendered(series: &[Series]) -> Vec<String> {
    series.iter().map(|series| render(&series.metric)).collect()
}

#[test]
fn sorts_instant_results_like_prometheus() {
    let (schema, series) = instant(&[
        ("host=a", Some(2.0)),
        ("host=b", Some(f64::NAN)),
        ("host=c", Some(-1.0)),
    ]);
    let ascending = sort_instant(&SortOrder::Asc, &schema, series.clone()).unwrap();
    assert_eq!(rendered(&ascending), ["host=c", "host=a", "host=b"]);
    let descending = sort_instant(&SortOrder::Desc, &schema, series).unwrap();
    assert_eq!(rendered(&descending), ["host=a", "host=c", "host=b"]);

    // Go compares with `<`, so a zero ties with its negative and the label set decides, and NaN
    // ranks last for both directions.
    let (schema, series) = instant(&[("host=b", Some(-0.0)), ("host=a", Some(0.0))]);
    let ascending = sort_instant(&SortOrder::Asc, &schema, series.clone()).unwrap();
    assert_eq!(rendered(&ascending), ["host=a", "host=b"]);
    let descending = sort_instant(&SortOrder::Desc, &schema, series).unwrap();
    assert_eq!(rendered(&descending), ["host=a", "host=b"]);
    let (schema, series) = instant(&[
        ("host=a", Some(f64::NAN)),
        ("host=b", Some(1.0)),
        ("host=c", Some(f64::NAN)),
        ("host=d", Some(0.0)),
    ]);
    let ascending = sort_instant(&SortOrder::Asc, &schema, series.clone()).unwrap();
    assert_eq!(
        rendered(&ascending),
        ["host=d", "host=b", "host=c", "host=a"]
    );
    let descending = sort_instant(&SortOrder::Desc, &schema, series).unwrap();
    assert_eq!(
        rendered(&descending),
        ["host=b", "host=d", "host=c", "host=a"]
    );

    let (schema, series) = instant(&[
        ("host=x10", Some(1.0)),
        ("host=x9", Some(1.0)),
        ("host=x9,job=a", Some(1.0)),
        ("host=x", Some(1.0)),
    ]);
    let by_host = sort_instant(&SortOrder::ByLabel(names("host")), &schema, series.clone());
    assert_eq!(
        rendered(&by_host.unwrap()),
        ["host=x", "host=x9", "host=x9,job=a", "host=x10"]
    );
    let by_host_desc = sort_instant(&SortOrder::ByLabelDesc(names("host")), &schema, series);
    assert_eq!(
        rendered(&by_host_desc.unwrap()),
        ["host=x10", "host=x9,job=a", "host=x9", "host=x"]
    );
}

/// `natsort.Compare` holds both ways for "1" and "01"; sorting many such labels must not panic.
#[test]
fn sort_by_label_accepts_inconsistent_natural_order() {
    // This input makes `slice::sort_by` panic with this comparator on Rust 1.98.
    let hosts: Vec<String> = (0..100)
        .map(|i| format!("host={}{}", "0".repeat(i / 3 % 3), i * 7 % 10))
        .collect();
    let values: Vec<(&str, Option<f64>)> = hosts
        .iter()
        .map(|host| (host.as_str(), Some(1.0)))
        .collect();
    let (schema, series) = instant(&values);
    for order in [
        SortOrder::ByLabel(names("host")),
        SortOrder::ByLabelDesc(names("host")),
    ] {
        let sorted = sort_instant(&order, &schema, series.clone()).unwrap();
        assert_eq!(sorted.len(), 100);
    }
}

/// NaNs form one run after the numbers in both directions and follow descending label order, so
/// their arrival order does not change the result.
#[test]
fn sort_orders_nan_runs_by_descending_labels_whatever_the_input_order() {
    let values: Vec<(&str, Option<f64>)> = vec![
        ("host=a", Some(f64::NAN)),
        ("host=b", Some(2.0)),
        ("host=c", Some(f64::NAN)),
        ("host=d", Some(-0.0)),
        ("host=e", Some(0.0)),
        ("host=f", Some(f64::NAN)),
        ("host=g", Some(1.0)),
    ];
    let mut reversed = values.clone();
    reversed.reverse();

    for (order, expected) in [
        (
            SortOrder::Asc,
            vec![
                "host=d", "host=e", "host=g", "host=b", "host=f", "host=c", "host=a",
            ],
        ),
        (
            SortOrder::Desc,
            vec![
                "host=b", "host=g", "host=d", "host=e", "host=f", "host=c", "host=a",
            ],
        ),
    ] {
        let (schema, series) = instant(&values);
        let forward = sort_instant(&order, &schema, series).unwrap();
        let (schema, series) = instant(&reversed);
        let backward = sort_instant(&order, &schema, series).unwrap();

        assert_eq!(rendered(&forward), expected, "{order:?}");
        assert_eq!(rendered(&backward), expected, "{order:?}");
    }
}

/// Only the ties move: the distinct values keep their ranks, and each run of equal values comes out
/// in label order rather than in the order its members arrived in.
#[test]
fn sort_breaks_only_the_ties_between_equal_values() {
    let (schema, series) = instant(&[
        ("host=d", Some(2.0)),
        ("host=b", Some(3.0)),
        ("host=c", Some(2.0)),
        ("host=a", Some(3.0)),
        ("host=f", Some(1.0)),
    ]);
    let ascending = sort_instant(&SortOrder::Asc, &schema, series.clone()).unwrap();
    assert_eq!(
        rendered(&ascending),
        ["host=f", "host=c", "host=d", "host=a", "host=b"]
    );
    let descending = sort_instant(&SortOrder::Desc, &schema, series).unwrap();
    assert_eq!(
        rendered(&descending),
        ["host=a", "host=b", "host=c", "host=d", "host=f"]
    );
}

/// A tie is decided by the whole label set `labels.Compare` reads, `__name__` included and the
/// shorter set first, not by whichever label happens to differ.
#[test]
fn sort_breaks_ties_by_the_full_label_set() {
    let (schema, series) = instant(&[
        ("host=a,job=y", Some(1.0)),
        ("host=b", Some(1.0)),
        ("host=a,job=x", Some(1.0)),
        ("__name__=n,host=a", Some(1.0)),
        ("__name__=m,host=a", Some(1.0)),
        ("__name__=m,Host=a", Some(1.0)),
        ("Host=b", Some(1.0)),
        ("host=a", Some(1.0)),
    ]);
    let ascending = sort_instant(&SortOrder::Asc, &schema, series).unwrap();
    assert_eq!(
        rendered(&ascending),
        [
            "Host=a,__name__=m",
            "Host=b",
            "__name__=m,host=a",
            "__name__=n,host=a",
            "host=a",
            "host=a,job=x",
            "host=a,job=y",
            "host=b",
        ]
    );
}

#[test]
fn natural_order_follows_natsort() {
    assert!(natural_less("a", "a1"));
    assert!(!natural_less("a1", "a"));
    assert!(natural_less("x9", "x10"));
    assert!(!natural_less("10", "9"));
    // A digit run too long for an i64 compares as a string, like Go's strconv.Atoi failing.
    assert!(natural_less("20000000000000000000", "3"));
}

#[test]
fn rejects_value_operators_over_several_fields() {
    let schema = schema(1, 2);
    assert!(matches!(
        topk(1.0, true, &Grouping::By(Vec::new()), &schema, &[]),
        Err(DataFusionError::NotImplemented(_))
    ));
    assert!(matches!(
        scalar(&schema, &[]),
        Err(DataFusionError::NotImplemented(_))
    ));
}

/// Prometheus returns nothing for `k` below 1 and rejects NaN and values out of int64.
#[test]
fn topk_validates_k_like_prometheus() {
    let schema = schema(1, 1);
    let series = vec![build(&schema, metric("__name__=a"), &vec![vec![Some(1.0)]]).unwrap()];
    // Prometheus' `maxInt64` is 9223372036854774784, one float step below 2^63.
    for k in [f64::NAN, f64::INFINITY, 9_223_372_036_854_774_784.0] {
        assert!(
            topk(k, true, &Grouping::By(Vec::new()), &schema, &series).is_err(),
            "{k}"
        );
    }
    for k in [0.5, f64::NEG_INFINITY] {
        let result = topk(k, false, &Grouping::By(Vec::new()), &schema, &series).unwrap();
        assert!(result.is_empty(), "{k}");
    }
}

/// Each field of `absent` is 1 where that field has no sample.
#[test]
fn absent_evaluates_fields_independently() {
    let schema = schema(2, 2);
    let input = vec![vec![Some(3.0), None], vec![None, Some(4.0)]];
    let series = vec![build(&schema, metric("__name__=a"), &input).unwrap()];
    let result = absent(&schema, &series, metric("-"))
        .unwrap()
        .expect("both positions are absent in one field");
    // A row is kept when either field has a value, so both positions form one run.
    assert_eq!(piece_ranges(std::slice::from_ref(&result)), vec![(0, 2)]);
    let expected = vec![vec![None, Some(1.0)], vec![Some(1.0), None]];
    assert_pieces_eq(std::slice::from_ref(&result), &expected, &metric("-"));
}

#[test]
fn select_operators_read_a_sparse_axis_by_its_positions() {
    let schema = schema(8, 1);
    let labels = Labels::from([("host".to_string(), "a".to_string())]);
    let mut points = Points::new();
    for position in [1, 2, 6] {
        points.insert(position, f64::to_bits(1.0));
    }
    let sparse = sparse_series(&schema, &labels, &points).unwrap();
    assert_eq!(sparse.time.len(), 3);

    let absent_series = absent(&schema, std::slice::from_ref(&sparse), metric("-"))
        .unwrap()
        .expect("the sparse series holds five absent positions");
    let dense = crate::grid_series::reference::stitch(std::slice::from_ref(&absent_series));
    assert_eq!(
        dense
            .iter()
            .enumerate()
            .filter(|(_, row)| row[0].is_some())
            .map(|(index, _)| index)
            .collect::<Vec<_>>(),
        vec![0, 3, 4, 5, 7],
        "absent must hold a value exactly where the sparse series holds none"
    );

    let scalar_series = scalar(&schema, std::slice::from_ref(&sparse)).unwrap();
    assert_eq!(
        scalar_series.time.len(),
        8,
        "a scalar exists at every point"
    );
    let mut cursor = scalar_series.fields.as_slice()[0].cursor();
    let values = scalar_series
        .time
        .positions()
        .map(|(position, row)| (position, cursor.at(row)))
        .collect::<Vec<_>>();
    assert!(matches!(values[1].1, SampleRef::Float(value) if value == 1.0));
    assert!(matches!(values[6].1, SampleRef::Float(value) if value == 1.0));
    assert!(matches!(values[3].1, SampleRef::Float(value) if value.is_nan()));
}

/// Sparse inputs: `a` holds 5 at 0 and 6, `b` holds 5 at 0 and 4 at 6. The tie at 0 goes to `a`;
/// `bottomk(1)` picks `b` at 6, a winner in a later run.
#[test]
fn topk_breaks_ties_across_a_gap_by_label_order() {
    let schema = schema(10, 1);
    let operand = |name: &str, points: &[(usize, f64)]| -> Series {
        let labels = Labels::from([("host".to_string(), name.to_string())]);
        let points: Points = points
            .iter()
            .map(|&(position, value)| (position, f64::to_bits(value)))
            .collect();
        sparse_series(&schema, &labels, &points).expect("the series holds a value")
    };
    let a = operand("a", &[(0, 5.0), (6, 5.0)]);
    let b = operand("b", &[(0, 5.0), (6, 4.0)]);
    assert_eq!(run_ranges(&a), vec![(0, 1), (6, 1)]);
    assert_eq!(run_ranges(&b), vec![(0, 1), (6, 1)]);
    let series = vec![a, b];

    let result = topk(1.0, true, &Grouping::By(Vec::new()), &schema, &series).unwrap();
    assert_eq!(
        result.len(),
        1,
        "one series wins at both points: {result:?}"
    );
    assert_eq!(
        run_ranges(&result[0]),
        vec![(0, 1), (6, 1)],
        "the winner keeps the positions it won at, across the gap"
    );
    assert_eq!(result[0].time.len(), 2);
    let mut expected = vec![vec![None]; 10];
    expected[0] = vec![Some(5.0)];
    expected[6] = vec![Some(5.0)];
    assert_result_eq(Some(&result[0]), &expected, &metric("host=a"));

    let result = topk(2.0, true, &Grouping::By(Vec::new()), &schema, &series).unwrap();
    assert_eq!(result.len(), 2, "both series are selected: {result:?}");
    let mut all = piece_ranges(&result);
    all.sort_unstable();
    assert_eq!(
        all,
        vec![(0, 1), (0, 1), (6, 1), (6, 1)],
        "both series keep both of their positions"
    );
    let by_label = |list: &[Series], name: &str| -> Series {
        list.iter()
            .find(|series| series.metric.get("host") == Some(name))
            .unwrap_or_else(|| panic!("no series {name}: {list:?}"))
            .clone()
    };
    let mut second = vec![vec![None]; 10];
    second[0] = vec![Some(5.0)];
    second[6] = vec![Some(4.0)];
    let winner = by_label(&result, "b");
    assert_result_eq(Some(&winner), &second, &metric("host=b"));

    let result = topk(1.0, false, &Grouping::By(Vec::new()), &schema, &series).unwrap();
    assert_eq!(result.len(), 2, "each series wins one point: {result:?}");
    let mut ranges = piece_ranges(&result);
    ranges.sort_unstable();
    assert_eq!(ranges, vec![(0, 1), (6, 1)]);
    let mut first = vec![vec![None]; 10];
    first[0] = vec![Some(5.0)];
    let smallest = by_label(&result, "a");
    assert_result_eq(Some(&smallest), &first, &metric("host=a"));
    let mut last = vec![vec![None]; 10];
    last[6] = vec![Some(4.0)];
    let later = by_label(&result, "b");
    assert_result_eq(Some(&later), &last, &metric("host=b"));
}
