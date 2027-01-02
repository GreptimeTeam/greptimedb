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

use std::ops::Range;
use std::sync::Arc;

use datafusion::arrow::array::{Float64Array, Float64Builder, TimestampMillisecondArray};
use datafusion::common::DataFusionError;
use datafusion::logical_expr::{ScalarUDF, Volatility};
use datafusion::physical_plan::ColumnarValue;
use datafusion_expr::create_udf;
use datatypes::arrow::array::Array;
use datatypes::arrow::datatypes::DataType;

use crate::functions::extract_range_array;
use crate::range_array::RangeArray;

/// The transitions `changes` and `resets` count between consecutive samples.
#[derive(Clone, Copy)]
pub(crate) enum EdgeKind {
    Changes,
    Resets,
}

pub(super) fn scalar_udf(name: &'static str, kind: EdgeKind) -> ScalarUDF {
    create_udf(
        name,
        input_type(),
        DataType::Float64,
        Volatility::Volatile,
        Arc::new(
            move |input: &[ColumnarValue]| -> Result<ColumnarValue, DataFusionError> {
                calc(input, name, kind)
            },
        ) as _,
    )
}

fn input_type() -> Vec<DataType> {
    vec![
        RangeArray::convert_data_type(TimestampMillisecondArray::new_null(0).data_type().clone()),
        RangeArray::convert_data_type(Float64Array::new_null(0).data_type().clone()),
    ]
}

fn calc(
    input: &[ColumnarValue],
    name: &str,
    kind: EdgeKind,
) -> Result<ColumnarValue, DataFusionError> {
    assert_eq!(input.len(), 2);

    let timestamp_ranges = extract_range_array(&input[0])?;
    let value_ranges = extract_range_array(&input[1])?;
    if timestamp_ranges.len() != value_ranges.len() {
        return Err(DataFusionError::Execution(format!(
            "RangeArray have different lengths in PromQL function {name}: array1={}, array2={}",
            timestamp_ranges.len(),
            value_ranges.len()
        )));
    }

    timestamp_ranges
        .values()
        .as_any()
        .downcast_ref::<TimestampMillisecondArray>()
        .unwrap();
    let values = value_ranges
        .values()
        .as_any()
        .downcast_ref::<Float64Array>()
        .unwrap();
    let requested_edges = validate_windows(&timestamp_ranges, &value_ranges, name)?;
    let result = if values.null_count() > 0 {
        // Nullable series can have gaps between consecutive samples, which
        // the prefix index over physically adjacent slots cannot represent.
        let mut edges = NullableEdges::default();
        evaluate_windows(&value_ranges, name, |window| {
            edges.evaluate(values, window, kind)
        })?
    } else {
        let raw = values.values();
        let prefix =
            (!should_scan_direct(requested_edges, raw.len())).then(|| build_prefix(raw, kind));
        evaluate_windows(&value_ranges, name, |window| {
            Some(match &prefix {
                Some(prefix) => prefix[window.end - 1] - prefix[window.start],
                None if window.len() == 1 => 0,
                None => count_edges(&raw[window], kind),
            })
        })?
    };
    Ok(ColumnarValue::Array(Arc::new(result)))
}

fn evaluate_windows(
    ranges: &RangeArray,
    name: &str,
    mut count: impl FnMut(Range<usize>) -> Option<u64>,
) -> Result<Float64Array, DataFusionError> {
    let mut result = Float64Builder::with_capacity(ranges.len());
    for index in 0..ranges.len() {
        let (offset, len) = range_at(ranges, index, name)?;
        let end = checked_end(offset, len, index, name)?;
        if len == 0 {
            result.append_null();
        } else {
            result.append_option(count(offset..end).map(|count| count as f64));
        }
    }
    Ok(result.finish())
}

fn validate_windows(
    timestamps: &RangeArray,
    values: &RangeArray,
    name: &str,
) -> Result<usize, DataFusionError> {
    let mut requested_edges = 0usize;
    for index in 0..values.len() {
        let (timestamp_offset, timestamp_len) = range_at(timestamps, index, name)?;
        let (value_offset, value_len) = range_at(values, index, name)?;
        if timestamp_len != value_len {
            return Err(DataFusionError::Execution(format!(
                "RangeArray's element {index} have different lengths in PromQL function {name}: array1={timestamp_len}, array2={value_len}"
            )));
        }
        checked_end(timestamp_offset, timestamp_len, index, name)?;
        checked_end(value_offset, value_len, index, name)?;
        requested_edges = requested_edges.saturating_add(value_len.saturating_sub(1));
    }
    Ok(requested_edges)
}

fn range_at(
    ranges: &RangeArray,
    index: usize,
    name: &str,
) -> Result<(usize, usize), DataFusionError> {
    ranges.get_offset_length(index).ok_or_else(|| {
        DataFusionError::Execution(format!(
            "RangeArray's element {index} is unavailable in PromQL function {name}"
        ))
    })
}

fn checked_end(
    offset: usize,
    len: usize,
    index: usize,
    name: &str,
) -> Result<usize, DataFusionError> {
    offset.checked_add(len).ok_or_else(|| {
        DataFusionError::Execution(format!(
            "RangeArray's element {index} has an invalid range in PromQL function {name}"
        ))
    })
}

fn should_scan_direct(requested_edges: usize, backing_len: usize) -> bool {
    requested_edges <= backing_len.saturating_sub(1)
}

fn build_prefix(values: &[f64], kind: EdgeKind) -> Vec<u64> {
    let mut prefix = Vec::with_capacity(values.len());
    prefix.push(0);
    for index in 1..values.len() {
        prefix.push(prefix[index - 1] + u64::from(is_edge(values[index - 1], values[index], kind)));
    }
    prefix
}

/// Counts `kind` edges between consecutive `values`.
pub(crate) fn count_edges(values: &[f64], kind: EdgeKind) -> u64 {
    let mut count = 0;
    for index in 1..values.len() {
        count += u64::from(is_edge(values[index - 1], values[index], kind));
    }
    count
}

/// Edges between consecutive valid samples in a sliding window.
#[derive(Default)]
struct NullableEdges {
    window: Range<usize>,
    first: usize,
    last: Option<f64>,
    count: u64,
}

impl NullableEdges {
    fn evaluate(
        &mut self,
        values: &Float64Array,
        window: Range<usize>,
        kind: EdgeKind,
    ) -> Option<u64> {
        if window.len() == 1 {
            return values.is_valid(window.start).then_some(0);
        }
        if window.len() == 2 {
            return match (
                values.is_valid(window.start),
                values.is_valid(window.start + 1),
            ) {
                (false, false) => None,
                (true, true) => Some(u64::from(is_edge(
                    values.value(window.start),
                    values.value(window.start + 1),
                    kind,
                ))),
                _ => Some(0),
            };
        }

        let mut scan_from = self.window.end;
        // Expiring a sample also scans for its successor. Rebuild if the
        // window retreats or at least half of the slots would expire.
        if window.start < self.window.start
            || window.end < self.window.end
            || window.start - self.window.start >= self.window.len().div_ceil(2)
        {
            self.last = None;
            self.count = 0;
            scan_from = window.start;
        } else {
            // An edge leaves as soon as its first sample does, even if the
            // new left boundary lies in a gap between the two samples.
            while self.last.is_some() && self.first < window.start {
                let Some(next) = (self.first + 1..self.window.end).find(|&i| values.is_valid(i))
                else {
                    self.last = None;
                    break;
                };
                self.count -=
                    u64::from(is_edge(values.value(self.first), values.value(next), kind));
                self.first = next;
            }
        }

        let raw = values.values();
        for i in scan_from..window.end {
            if values.is_null(i) {
                continue;
            }
            let current = raw[i];
            if let Some(previous) = self.last.replace(current) {
                self.count += u64::from(is_edge(previous, current, kind));
            } else {
                self.first = i;
            }
        }
        self.window = window;
        self.last.map(|_| self.count)
    }
}

fn is_edge(previous: f64, current: f64, kind: EdgeKind) -> bool {
    match kind {
        EdgeKind::Changes => previous != current && !(previous.is_nan() && current.is_nan()),
        EdgeKind::Resets => current < previous,
    }
}

#[cfg(test)]
mod test {
    use super::*;

    #[test]
    fn adaptive_gate_uses_direct_scan_at_threshold() {
        assert!(should_scan_direct(4, 5));
        assert!(!should_scan_direct(5, 5));
        assert!(should_scan_direct(0, 0));
    }

    #[test]
    fn nullable_edges_expire_across_gaps() {
        let values = Float64Array::from(vec![
            Some(7.0),
            None,
            None,
            Some(1.0),
            None,
            Some(3.0),
            None,
            None,
            None,
            Some(2.0),
        ]);
        let mut changes = NullableEdges::default();
        let mut resets = NullableEdges::default();
        for (window, changed, reset) in [
            (0..4, Some(1), Some(1)),
            (1..6, Some(1), Some(0)),
            (2..6, Some(1), Some(0)),
            (4..9, Some(0), Some(0)),
            (5..9, Some(0), Some(0)),
            (6..9, None, None),
            (6..10, Some(0), Some(0)),
            (3..10, Some(2), Some(1)),
            (3..6, Some(1), Some(0)),
            (0..2, Some(0), Some(0)),
            (1..3, None, None),
        ] {
            assert_eq!(
                changes.evaluate(&values, window.clone(), EdgeKind::Changes),
                changed
            );
            assert_eq!(resets.evaluate(&values, window, EdgeKind::Resets), reset);
        }
    }
}
