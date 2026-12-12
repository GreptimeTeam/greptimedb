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
use std::time::{Duration, UNIX_EPOCH};

use datafusion::execution::memory_pool::{GreedyMemoryPool, MemoryPool};
use datatypes::arrow::array::Float64Array;
use datatypes::arrow::buffer::{Buffer, ScalarBuffer};
use datatypes::series::raw::{RawSeriesChunk, RawTimestamps};
use datatypes::series::samples::{FieldSpec, SampleRef, Samples, SeriesFields, SeriesSchema};
use datatypes::series::{Label, SeriesLabels, SeriesOrdering};
use promql::native::execute::{InputId, NativeExecutionState, NativeExecutor};
use promql_parser::parser::EvalStmt;
use query::promql::native_compile::compile;

/// One result series: its values, the grid timestamps it holds, its metric name and its tags.
type ResultSeries = (Vec<f64>, Vec<i64>, Option<String>, Vec<(String, String)>);

fn stmt(query: &str, start: u64, end: u64, step: u64, lookback: u64) -> EvalStmt {
    EvalStmt {
        expr: promql_parser::parser::parse(query).unwrap(),
        start: UNIX_EPOCH + Duration::from_millis(start),
        end: UNIX_EPOCH + Duration::from_millis(end),
        interval: Duration::from_millis(step),
        lookback_delta: Duration::from_millis(lookback),
    }
}

fn schema() -> Arc<SeriesSchema> {
    Arc::new(SeriesSchema {
        fields: vec![FieldSpec {
            name: "value".into(),
        }]
        .into(),
        eval_grid: None,
    })
}

/// The one source series of the fixture: `presence_metric{instance="i1", cpu="cpu2"}`.
fn raw(times: &[i64], values: &[Option<f64>]) -> RawSeriesChunk {
    let metric = SeriesLabels::try_new(
        Some("presence_metric".into()),
        vec![
            Label {
                name: "instance".into(),
                value: "i1".into(),
            },
            Label {
                name: "cpu".into(),
                value: "cpu2".into(),
            },
        ],
    )
    .unwrap();
    RawSeriesChunk::try_new(
        &schema(),
        Buffer::from(vec![1]),
        Some(metric),
        RawTimestamps::try_new(ScalarBuffer::from(times.to_vec())).unwrap(),
        SeriesFields::try_from_vec(vec![Samples::from_float(Float64Array::from(
            values.to_vec(),
        ))])
        .unwrap(),
        true,
    )
    .unwrap()
}

fn run(
    query: &str,
    start: u64,
    end: u64,
    step: u64,
    lookback: u64,
    times: &[i64],
    values: &[Option<f64>],
) -> Vec<ResultSeries> {
    let stmt = stmt(query, start, end, step, lookback);
    let tree = compile(&stmt, schema(), SeriesOrdering::KeyThenTime).unwrap();
    let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(1 << 24));
    let state = NativeExecutionState::try_new(&tree, pool, None).unwrap();
    let mut executor = NativeExecutor::new(state);
    executor
        .push_raw(InputId::new(0), raw(times, values))
        .unwrap();
    executor
        .finish()
        .unwrap()
        .into_iter()
        .map(|chunk| {
            let positions: Vec<i64> = chunk
                .series
                .time
                .positions()
                .map(|(point, _)| chunk.series.time.grid().unwrap().timestamps().unwrap()[point])
                .collect();
            let values: Vec<f64> = chunk
                .series
                .fields
                .get(0)
                .unwrap()
                .iter()
                .filter_map(|sample| match sample {
                    SampleRef::Float(value) => Some(value),
                    _ => None,
                })
                .collect();
            (
                values,
                positions,
                chunk.series.metric.name().map(str::to_string),
                chunk
                    .series
                    .metric
                    .tags()
                    .iter()
                    .map(|label| (label.name.to_string(), label.value.to_string()))
                    .collect(),
            )
        })
        .collect()
}

/// A row whose fields are all `NULL` holds no sample, so it does not shadow the older sample the
/// lookback window still reaches: `NULL` fields are missing samples, not zero-valued ones.
#[test]
fn an_all_null_row_does_not_hide_an_older_sample_in_the_lookback_window() {
    // `i1/cpu2` holds a sample at 0s and an all-`NULL` row at 200s.
    let times = [0, 200_000];
    let values = [Some(20.0), None];
    let (start, end, step, lookback) = (0, 600_000, 200_000, 300_000);

    // At 200s the window `(-100s, 200s]` holds the sample at 0s, so the point reads it.
    let selected = run(
        r#"presence_metric{instance="i1"}"#,
        start,
        end,
        step,
        lookback,
        &times,
        &values,
    );
    assert_eq!(selected.len(), 1);
    assert_eq!(selected[0].0, [20.0, 20.0], "at 0s and 200s");
    assert_eq!(selected[0].1[..2], [0, 200_000]);

    // At 400s the window `(100s, 400s]` holds the all-`NULL` row alone, so `cpu2` has no value
    // there and the aggregation has no group for it; at 600s the window no longer reaches 200s.
    let counted = run(
        r#"count(presence_metric{instance="i1"}) by (cpu)"#,
        start,
        end,
        step,
        lookback,
        &times,
        &values,
    );
    assert_eq!(counted.len(), 1, "one group: {counted:?}");
    assert_eq!(counted[0].0, [1.0, 1.0], "at 0s and 200s");
    assert_eq!(counted[0].1, [0, 200_000]);
    assert_eq!(counted[0].3, [("cpu".to_string(), "cpu2".to_string())]);
}
