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

//! Benchmarks explicit raw frame decoding for repeated label patterns.
//!
//! Run with `cargo bench -p datatypes --bench frame_decode`.

use std::hint::black_box;
use std::sync::Arc;

use arrow::array::Float64Array;
use arrow::buffer::{Buffer, ScalarBuffer};
use arrow::record_batch::RecordBatch;
use criterion::{BatchSize, Criterion, Throughput, criterion_group, criterion_main};
use datatypes::series::frame::{
    FrameLabelMode, SeriesFrameBuilder, SeriesFrameCursor, SeriesFrameDecoder,
};
use datatypes::series::raw::{RawSeriesChunk, RawTimestamps};
use datatypes::series::samples::{FieldSpec, Samples, SeriesFields, SeriesSchema};
use datatypes::series::{Label, SeriesLabels};

const ROWS: usize = 8192;
const POINTS_PER_ROW: usize = 6;

const CASES: [(&str, usize, usize, bool); 4] = [
    ("18_tags_16_stable", 18, 16, false),
    ("18_tags_values_change", 18, 0, false),
    ("2_tags_values_change", 2, 0, false),
    ("18_tags_zero_reuse", 18, 0, true),
];

fn series_schema() -> SeriesSchema {
    SeriesSchema {
        fields: vec![FieldSpec {
            name: Arc::from("value"),
        }]
        .into(),
        eval_grid: None,
    }
}

fn build_batch(
    schema: &SeriesSchema,
    tag_count: usize,
    stable_count: usize,
    change_names: bool,
) -> RecordBatch {
    let mut builder =
        SeriesFrameBuilder::try_new(schema, FrameLabelMode::Explicit, None, ROWS + 1, usize::MAX)
            .unwrap();
    let timestamps = RawTimestamps::try_new(ScalarBuffer::from(
        (0..POINTS_PER_ROW as i64).collect::<Vec<_>>(),
    ))
    .unwrap();
    let samples = Samples::from_float(Float64Array::from(vec![Some(1.0_f64); POINTS_PER_ROW]));

    for series in 0..ROWS {
        let metric = if change_names {
            format!("reuse_prefix_m{series:04}__")
        } else {
            "cpu".to_string()
        };
        let tags = (0..tag_count)
            .map(|tag| {
                let name = if change_names {
                    format!("reuse_prefix_n{series:04}{tag:02}")
                } else {
                    format!("tag_{tag:02}")
                };
                let value = if change_names {
                    format!("reuse_prefix_v{series:04}{tag:02}")
                } else if stable_count > 0 {
                    if tag < stable_count {
                        format!("stable_{tag:02}")
                    } else {
                        format!("changed_{series:04}_{tag:02}")
                    }
                } else if tag_count == 2 {
                    format!("narrow_{series:04}_{tag:02}")
                } else {
                    format!("value_{series}_{tag:02}")
                };
                Label {
                    name: Arc::from(name),
                    value: Arc::from(value),
                }
            })
            .collect();
        let labels = SeriesLabels::try_new(Some(Arc::from(metric)), tags).unwrap();
        let chunk = RawSeriesChunk::try_new(
            schema,
            Buffer::from(series.to_le_bytes().to_vec()),
            Some(labels),
            timestamps.clone(),
            SeriesFields::one(samples.clone()),
            true,
        )
        .unwrap();
        let mut cursor =
            SeriesFrameCursor::try_new_raw(schema, FrameLabelMode::Explicit, chunk).unwrap();
        assert!(cursor.append_to(&mut builder).unwrap().is_none());
    }

    let batch = builder.flush().unwrap().expect("single frame batch");
    assert_eq!(batch.num_rows(), ROWS);
    batch
}

fn bench_frame_decode(c: &mut Criterion) {
    let schema = series_schema();
    let decoder = SeriesFrameDecoder::try_new(&schema, FrameLabelMode::Explicit, None).unwrap();
    let mut group = c.benchmark_group("frame_decode_raw_explicit");
    group.throughput(Throughput::Elements(ROWS as u64));
    for &(case_name, tag_count, stable_count, change_names) in &CASES {
        let batch = build_batch(&schema, tag_count, stable_count, change_names);
        assert_eq!(decoder.decode_raw(&batch).unwrap().len(), ROWS);
        group.bench_function(case_name, |b| {
            b.iter_batched(
                || (),
                |()| decoder.decode_raw(black_box(&batch)).unwrap(),
                BatchSize::PerIteration,
            );
        });
    }
    group.finish();
}

criterion_group!(benches, bench_frame_decode);
criterion_main!(benches);
