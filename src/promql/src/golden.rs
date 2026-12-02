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

//! Fixtures evaluated by the Prometheus engine; each fixture's header names its generator.

use std::sync::Arc;

use datatypes::arrow::array::Float64Array;
use datatypes::series::SeriesLabels;
use datatypes::series::samples::{
    FieldSpec, SampleRef, Samples, Series, SeriesFields, SeriesSchema,
};
use datatypes::series::time::{EvalGrid, GridRange, GridSpec, TimeAxis};

use crate::grid_series::reference::{Labels, close, metric_of};

type Points = Vec<(usize, f64)>;

pub(crate) struct Case {
    pub(crate) header: Vec<String>,
    pub(crate) expr: String,
    pub(crate) schema: Arc<SeriesSchema>,
    pub(crate) series: Vec<Series>,
    pub(crate) scalar: Option<Series>,
    pub(crate) result: Vec<(SeriesLabels, Points)>,
}

/// One `case` block of a fixture as written: the text after `case`, the `expr` and `grid` lines,
/// the `<kind> <labels> ; <points>` lines in order, and the `error` line.
pub(crate) struct Block<'a> {
    pub(crate) header: &'a str,
    pub(crate) expr: Option<&'a str>,
    pub(crate) grid: GridSpec,
    pub(crate) lines: Vec<Line<'a>>,
    pub(crate) error: Option<&'a str>,
}

pub(crate) struct Line<'a> {
    pub(crate) kind: &'a str,
    /// Label pairs joined by the fixture's separator; `-` or empty for none.
    pub(crate) label_text: &'a str,
    /// `index:value` pairs in ascending order: a grid index (or a millisecond timestamp) and hex
    /// bits, or `H` and a native histogram.
    pub(crate) points: Vec<(i64, &'a str)>,
}

impl Line<'_> {
    /// Fixtures join label pairs by `,`, or by `|` where a label value may hold a comma.
    pub(crate) fn labels(&self, separator: char) -> Labels {
        parse_labels(self.label_text, separator)
    }

    /// The points keyed by grid index.
    pub(crate) fn float_points(&self) -> crate::grid_series::reference::Points {
        self.points
            .iter()
            .map(|&(index, bits)| (grid_index(index), u64::from_str_radix(bits, 16).unwrap()))
            .collect()
    }
}

pub(crate) fn grid_index(index: i64) -> usize {
    usize::try_from(index).expect("a grid index is not negative")
}

/// Splits a fixture into its `case` ... `end` blocks, skipping `#` comment lines.
pub(crate) fn blocks(text: &str) -> Vec<Block<'_>> {
    let mut blocks = Vec::new();
    let mut lines = text.lines().filter(|line| !line.starts_with('#'));
    while let Some(line) = lines.next() {
        let header = line.strip_prefix("case ").expect("case line");
        let (mut expr, mut grid, mut error) = (None, None, None);
        let mut block_lines = Vec::new();
        for line in lines.by_ref() {
            if line == "end" {
                break;
            }
            if let Some(text) = line.strip_prefix("expr ") {
                expr = Some(text);
            } else if let Some(text) = line.strip_prefix("grid ") {
                let spec: Vec<i64> = text.split(' ').map(|v| v.parse().unwrap()).collect();
                grid = Some(GridSpec::try_new(spec[0], spec[1], spec[2] as u64).unwrap());
            } else if let Some(text) = line.strip_prefix("error ") {
                error = Some(text);
            } else {
                let (head, points) = line.split_once(';').unwrap();
                let head = head.trim_end();
                let (kind, label_text) = head.split_once(' ').unwrap_or((head, ""));
                let points: Vec<(i64, &str)> = points
                    .split_whitespace()
                    .map(|point| {
                        let (index, value) = point.split_once(':').unwrap();
                        (index.parse().unwrap(), value)
                    })
                    .collect();
                assert!(
                    points.is_sorted_by(|(a, _), (b, _)| a < b),
                    "{header}: points must strictly ascend: {line}"
                );
                block_lines.push(Line {
                    kind,
                    label_text,
                    points,
                });
            }
        }
        blocks.push(Block {
            header,
            expr,
            grid: grid.expect("grid line"),
            lines: block_lines,
            error,
        });
    }
    blocks
}

/// Parses a fixture of `case`/`expr`/`grid`/`series`/`scalar`/`result`/`end` blocks.
pub(crate) fn cases(text: &str) -> Vec<Case> {
    blocks(text)
        .into_iter()
        .map(|block| {
            assert!(
                block.error.is_none(),
                "{}: these fixtures expect no errors",
                block.header
            );
            let schema = Arc::new(SeriesSchema {
                fields: vec![FieldSpec {
                    name: "value".into(),
                }]
                .into(),
                eval_grid: Some(Arc::new(EvalGrid::try_new(block.grid).unwrap())),
            });
            let mut case = Case {
                header: block.header.split(' ').map(String::from).collect(),
                expr: block.expr.expect("expr line").to_string(),
                series: Vec::new(),
                scalar: None,
                result: Vec::new(),
                schema,
            };
            for line in &block.lines {
                let metric = parse_metric(line.label_text);
                let points: Points = line
                    .float_points()
                    .into_iter()
                    .map(|(index, bits)| (index, f64::from_bits(bits)))
                    .collect();
                match line.kind {
                    "series" => {
                        if let Some(series) = grid_series(&case.schema, metric, &points) {
                            case.series.push(series);
                        }
                    }
                    "scalar" => case.scalar = grid_series(&case.schema, metric, &points),
                    "result" => case.result.push((metric, points)),
                    other => panic!("unknown line {other}"),
                }
            }
            case
        })
        .collect()
}

pub(crate) fn parse_metric(labels: &str) -> SeriesLabels {
    metric_of(&parse_labels(labels, ','))
}

fn parse_labels(text: &str, separator: char) -> Labels {
    text.split(separator)
        .filter(|pair| *pair != "-" && !pair.is_empty())
        .map(|pair| {
            let (name, value) = pair.split_once('=').unwrap();
            (name.to_string(), value.to_string())
        })
        .collect()
}

pub(crate) fn hex(bits: &str) -> f64 {
    f64::from_bits(u64::from_str_radix(bits, 16).unwrap())
}

/// Builds the trimmed series Eval produces: from the first to the last point, nulls between.
fn grid_series(schema: &SeriesSchema, metric: SeriesLabels, points: &Points) -> Option<Series> {
    let (&(start, _), &(last, _)) = points.first().zip(points.last())?;
    let mut values = vec![None; last - start + 1];
    for &(index, value) in points {
        values[index - start] = Some(value);
    }
    let range = GridRange::try_new(schema.eval_grid.clone().unwrap(), start, values.len()).unwrap();
    Some(
        Series::try_new(
            schema,
            metric,
            TimeAxis::Grid(range),
            SeriesFields::one(Samples::from_float(Float64Array::from(values))),
        )
        .unwrap(),
    )
}

/// Compares labels and the absolute range a result covers, and its values with [`close`] at
/// promql-compat's 1e-10.
///
/// One label set must arrive as one series: a gap belongs in the series' axis, not in a second
/// series, so two of `actual` sharing a label set fail the comparison rather than being folded
/// back together and hiding a wrong cut.
///
/// `actual` is whatever the operator produced: one series for a kernel with one output identity
/// (an `Option`, so `None` is "no row survived"), or one per output label set for a kernel with
/// several (an aggregation over groups). A producer that hands its result over in pieces folds
/// them itself before comparing, as [`fold_pieces`] does for a scan's chunks: this comparison
/// deliberately does not, so a wrong cut cannot hide behind it.
pub(crate) fn assert_result(case: &Case, actual: impl IntoIterator<Item = Series>) {
    let context = || format!("{} ({})", case.expr, case.header.join(" "));
    let mut actual = actual.into_iter().collect::<Vec<_>>();
    let mut seen: Vec<LabelKey> = Vec::new();
    for series in &actual {
        let key = label_key(&series.metric);
        assert!(
            !seen.contains(&key),
            "{}: label set {:?} arrived as more than one series; a gap belongs in the axis, not \
             in a second series",
            context(),
            key,
        );
        seen.push(key);
    }
    actual.sort_by_key(|series| label_key(&series.metric));
    let mut expected = case.result.iter().collect::<Vec<_>>();
    expected.sort_by_key(|(metric, _)| label_key(metric));
    assert_eq!(actual.len(), expected.len(), "{}", context());
    for (actual, (metric, points)) in actual.iter().zip(expected) {
        assert_eq!(&actual.metric, metric, "{}", context());
        if actual.time.grid().is_none() {
            panic!("{}: lost grid axis", context());
        }
        // The axis names the absolute position of every row, so a result of several runs is read
        // correctly instead of being addressed from its first position.
        // One forward cursor per field: the rows only increase, so this is one pass per field.
        let mut present = Vec::new();
        let mut cursors = actual
            .fields
            .iter()
            .map(|field| field.cursor())
            .collect::<Vec<_>>();
        for (point, row) in actual.time.positions() {
            for cursor in &mut cursors {
                match cursor.at(row).expect("the axis and the fields are aligned") {
                    SampleRef::Float(value) => present.push((point, value)),
                    SampleRef::Missing => {}
                    _ => panic!("{}: non-float output", context()),
                }
            }
        }
        assert_eq!(
            (actual.time.first_position(), actual.time.last_position()),
            (Some(points[0].0), Some(points.last().unwrap().0),),
            "{}: untrimmed range",
            context()
        );
        assert_eq!(present.len(), points.len(), "{}", context());
        for (&(index, actual), &(expected_index, expected)) in present.iter().zip(points) {
            assert_eq!(index, expected_index, "{}", context());
            assert!(
                close(actual, expected, 1e-10),
                "{} at {index}: {actual:e} ({:016x}) != {expected:e} ({:016x})",
                context(),
                actual.to_bits(),
                expected.to_bits(),
            );
        }
    }
}

/// Joins the pieces of each label set into one dense series, with a null where no piece held a
/// value. A label set handed over once stays as it is, several runs and all.
pub(crate) fn fold_pieces(pieces: Vec<Series>) -> Vec<Series> {
    let mut groups: Vec<(LabelKey, Vec<Series>)> = Vec::new();
    for piece in pieces {
        let key = label_key(&piece.metric);
        match groups.iter_mut().find(|(group, _)| *group == key) {
            Some((_, members)) => members.push(piece),
            None => groups.push((key, vec![piece])),
        }
    }
    groups
        .into_iter()
        .map(|(_, members)| {
            if members.len() == 1 {
                return members.into_iter().next().unwrap();
            }
            fold_one(members)
        })
        .collect()
}

/// Folds one label set's pieces into one series over the span they cover.
fn fold_one(pieces: Vec<Series>) -> Series {
    let metric = pieces[0].metric.clone();
    let fields = pieces[0].fields.len();
    let grid = match pieces[0].time.grid() {
        Some(grid) => grid.clone(),
        None => panic!("expected a grid series, got {:?}", pieces[0].time),
    };
    let mut rows: Vec<Option<Vec<Option<f64>>>> =
        (0..grid.spec().len as usize).map(|_| None).collect();
    for piece in &pieces {
        let mut cursors = piece
            .fields
            .iter()
            .map(|field| field.cursor())
            .collect::<Vec<_>>();
        for (position, row) in piece.time.positions() {
            let values: Vec<Option<f64>> = cursors
                .iter_mut()
                .map(
                    |field| match field.at(row).expect("the axis and the fields are aligned") {
                        SampleRef::Float(value) => Some(value),
                        SampleRef::Missing => None,
                        _ => panic!("a fixture only pins float outputs"),
                    },
                )
                .collect();
            if values.iter().any(Option::is_some) {
                assert!(
                    rows[position].is_none(),
                    "two pieces hold a value at position {position}"
                );
                rows[position] = Some(values);
            }
        }
    }
    let first = rows.iter().position(Option::is_some).unwrap_or(0);
    let last = rows.iter().rposition(Option::is_some).map_or(0, |i| i + 1);
    let rows = &rows[first..last.max(first)];
    let fields = (0..fields)
        .map(|field| {
            let values: Float64Array = rows
                .iter()
                .map(|row| row.as_ref().and_then(|row| row[field]))
                .collect();
            Samples::from_float(values)
        })
        .collect::<Vec<_>>();
    let fields = SeriesFields::try_from_vec(fields).unwrap();
    let time = GridRange::try_new(grid.clone(), first, rows.len()).unwrap();
    let schema = SeriesSchema {
        fields: (0..pieces[0].fields.len())
            .map(|index| FieldSpec {
                name: Arc::from(format!("f{index}")),
            })
            .collect::<Vec<_>>()
            .into(),
        eval_grid: Some(grid),
    };
    Series::try_new(&schema, metric, TimeAxis::Grid(time), fields).unwrap()
}

/// A label set as name/value pairs, the way the fixtures name one.
type LabelKey = Vec<(String, String)>;

fn label_key(metric: &SeriesLabels) -> LabelKey {
    let mut key = metric
        .tags()
        .iter()
        .map(|label| (label.name.to_string(), label.value.to_string()))
        .collect::<Vec<_>>();
    if let Some(name) = metric.name() {
        key.insert(0, ("__name__".into(), name.into()));
    }
    key
}
