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

use common_query::prometheus::PROMETHEUS_STALE_NAN_BITS;
use datafusion::arrow::array::{Float64Array, UInt32Array};
use datafusion::arrow::buffer::Buffer;
use datatypes::series::histogram::{
    BucketSideView, CounterResetHint, HistogramBatchBuilder, HistogramView,
};
use datatypes::series::raw::{RawSeriesChunk, RawTimestamps};
use datatypes::series::samples::{SampleRef, Samples, SeriesFields, SeriesSchema};
use datatypes::series::{Label, SeriesLabels};

use super::{merge_raw_identity_charging, merge_raw_label_set_charging};

/// The same merge, with accounting the tests do not measure.
fn merge_raw_identity(
    schema: &SeriesSchema,
    chunks: &[RawSeriesChunk],
) -> datafusion::common::Result<RawSeriesChunk> {
    merge_raw_identity_charging(schema, chunks, &mut |_| Ok(()), &mut |_| {})
}

fn schema(count: usize) -> SeriesSchema {
    SeriesSchema {
        fields: (0..count)
            .map(|i| datatypes::series::samples::FieldSpec {
                name: Arc::from(format!("f{i}")),
            })
            .collect::<Vec<_>>()
            .into(),
        eval_grid: None,
    }
}

fn labels(value: &str) -> SeriesLabels {
    SeriesLabels::try_new(
        Some(Arc::from("metric")),
        vec![Label {
            name: Arc::from("tag"),
            value: Arc::from(value),
        }],
    )
    .unwrap()
}

fn floats(chunk: &RawSeriesChunk, field: usize) -> Vec<f64> {
    chunk
        .fields
        .get(field)
        .unwrap()
        .iter()
        .map(|sample| match sample {
            SampleRef::Float(value) => value,
            _ => panic!("expected a float"),
        })
        .collect()
}

fn chunk(
    key: &[u8],
    label: &str,
    times: Vec<i64>,
    fields: Vec<Vec<Option<f64>>>,
) -> RawSeriesChunk {
    RawSeriesChunk::try_new(
        &schema(fields.len()),
        Buffer::from(key.to_vec()),
        Some(labels(label)),
        RawTimestamps::try_new(times.into()).unwrap(),
        SeriesFields::try_from_vec(
            fields
                .into_iter()
                .map(|values| Samples::from_float(Float64Array::from(values)))
                .collect(),
        )
        .unwrap(),
        false,
    )
    .unwrap()
}

#[test]
fn interleaved_pieces_merge_in_time_order() {
    let schema = schema(2);
    let result = merge_raw_identity(
        &schema,
        &[
            chunk(
                b"k",
                "v",
                vec![1, 3],
                vec![vec![Some(10.), Some(30.)], vec![Some(1.), Some(3.)]],
            ),
            chunk(
                b"k",
                "v",
                vec![2, 4],
                vec![vec![Some(20.), Some(40.)], vec![Some(2.), Some(4.)]],
            ),
        ],
    )
    .unwrap();
    assert_eq!(result.time.as_buffer().as_ref(), &[1, 2, 3, 4]);
    assert_eq!(floats(&result, 0), vec![10., 20., 30., 40.]);
    assert!(result.is_last);
}

#[test]
fn ordered_disjoint_pieces_concatenate_without_row_workspace() {
    let schema = schema(1);
    let chunks = [
        chunk(b"k", "v", vec![1, 2], vec![vec![Some(10.), Some(20.)]]),
        chunk(b"k", "v", vec![3, 4], vec![vec![Some(30.), Some(40.)]]),
    ];
    let result = merge_raw_identity(&schema, &chunks).unwrap();
    assert_eq!(result.time.as_buffer().as_ref(), &[1, 2, 3, 4]);
    assert_eq!(floats(&result, 0), vec![10., 20., 30., 40.]);

    let mut reserved = 0usize;
    let mut shrunk = 0usize;
    merge_raw_identity_charging(
        &schema,
        &chunks,
        &mut |bytes| {
            reserved += bytes;
            Ok(())
        },
        &mut |bytes| shrunk += bytes,
    )
    .unwrap();
    assert_eq!(
        reserved,
        4 * std::mem::size_of::<i64>() + 2 * std::mem::size_of::<Samples>()
    );
    assert_eq!(shrunk, 0);
}

#[test]
fn touching_ordered_chunks_use_general_duplicate_path() {
    let schema = schema(1);
    let chunks = [
        chunk(b"k", "v", vec![1, 2], vec![vec![Some(10.), Some(20.)]]),
        chunk(b"k", "v", vec![2, 3], vec![vec![Some(20.), Some(30.)]]),
    ];
    let mut reserved = 0usize;
    let mut shrunk = 0usize;
    let result = merge_raw_identity_charging(
        &schema,
        &chunks,
        &mut |bytes| {
            reserved += bytes;
            Ok(())
        },
        &mut |bytes| shrunk += bytes,
    )
    .unwrap();
    assert_eq!(result.time.as_buffer().as_ref(), &[1, 2, 3]);
    assert_eq!(shrunk, 2 * 4 * std::mem::size_of::<(i64, usize, usize)>());
    assert!(shrunk <= reserved);
}

#[test]
fn equal_duplicates_collapse_but_bit_differences_conflict() {
    assert!(
        merge_raw_identity(
            &schema(1),
            &[
                chunk(b"k", "v", vec![1], vec![vec![Some(1.)]]),
                chunk(b"k", "v", vec![1], vec![vec![Some(1.)]])
            ]
        )
        .is_ok()
    );
    for (left, right) in [
        (-0.0, 0.0),
        (
            f64::from_bits(0x7ff8_0000_0000_0001),
            f64::from_bits(0x7ff8_0000_0000_0002),
        ),
    ] {
        assert!(
            merge_raw_identity(
                &schema(1),
                &[
                    chunk(b"k", "v", vec![1], vec![vec![Some(left)]]),
                    chunk(b"k", "v", vec![1], vec![vec![Some(right)]])
                ]
            )
            .is_err()
        );
    }
    assert!(
        merge_raw_identity(
            &schema(1),
            &[
                chunk(b"k", "v", vec![1], vec![vec![None]]),
                chunk(b"k", "v", vec![1], vec![vec![Some(1.)]])
            ]
        )
        .is_err()
    );
}

#[test]
fn rejects_different_keys_labels_and_missing_labels() {
    assert!(
        merge_raw_identity(
            &schema(1),
            &[
                chunk(b"a", "v", vec![1], vec![vec![Some(1.)]]),
                chunk(b"b", "v", vec![2], vec![vec![Some(2.)]])
            ]
        )
        .is_err()
    );
    assert!(
        merge_raw_identity(
            &schema(1),
            &[
                chunk(b"a", "v", vec![1], vec![vec![Some(1.)]]),
                chunk(b"a", "other", vec![2], vec![vec![Some(2.)]])
            ]
        )
        .is_err()
    );
    let mut no_labels = chunk(b"a", "v", vec![1], vec![vec![Some(1.)]]);
    no_labels.metric = None;
    assert!(merge_raw_identity(&schema(1), &[no_labels]).is_err());
}

fn histogram_with(view: HistogramView<'_>) -> Samples {
    let mut builder = HistogramBatchBuilder::new();
    let index = builder.push(view).unwrap();
    Samples::try_from_histogram(
        UInt32Array::from(vec![Some(index)]),
        builder.finish().unwrap(),
    )
    .unwrap()
}

/// Two histograms are duplicates only when every property matches. Span offsets and lengths are
/// varied while keeping the layout valid and the bucket count equal.
#[test]
fn histogram_duplicates_compare_every_property() {
    let schema = schema(1);
    let make = |sample| RawSeriesChunk {
        identity: Buffer::from(b"k".to_vec()).into(),
        metric: Some(labels("v")),
        time: RawTimestamps::try_new(vec![1].into()).unwrap(),
        fields: SeriesFields::one(sample),
        is_last: false,
    };
    let positive = BucketSideView {
        span_offsets: &[0, 0],
        span_lengths: &[1, 1],
        buckets: &[1.0, 2.0],
    };
    let negative = BucketSideView {
        span_offsets: &[0, 0],
        span_lengths: &[1, 1],
        buckets: &[3.0, 4.0],
    };
    let base = HistogramView {
        schema: 1,
        count: 1.0,
        zero_count: 0.0,
        sum: 2.0,
        zero_threshold: 0.5,
        positive,
        negative,
        reset_hint: CounterResetHint::Unknown,
        start_timestamp: None,
        custom_values: &[],
    };
    assert!(
        merge_raw_identity(
            &schema,
            &[make(histogram_with(base)), make(histogram_with(base))]
        )
        .is_ok(),
        "identical histograms are duplicates"
    );

    let cases = [
        ("schema (1 vs 2)", HistogramView { schema: 2, ..base }),
        ("count (1.0 vs 2.0)", HistogramView { count: 2.0, ..base }),
        (
            "zero_count (0.0 vs 1.0)",
            HistogramView {
                zero_count: 1.0,
                ..base
            },
        ),
        ("sum (2.0 vs 3.0)", HistogramView { sum: 3.0, ..base }),
        (
            "zero_threshold (0.5 vs -0.0)",
            HistogramView {
                zero_threshold: -0.0,
                ..base
            },
        ),
        (
            "positive bucket value (2.0 vs 2.5)",
            HistogramView {
                positive: BucketSideView {
                    buckets: &[1.0, 2.5],
                    ..positive
                },
                ..base
            },
        ),
        (
            "negative bucket value (4.0 vs 4.5)",
            HistogramView {
                negative: BucketSideView {
                    buckets: &[3.0, 4.5],
                    ..negative
                },
                ..base
            },
        ),
        (
            "positive span offset ([0, 0] vs [1, 0])",
            HistogramView {
                positive: BucketSideView {
                    span_offsets: &[1, 0],
                    ..positive
                },
                ..base
            },
        ),
        (
            "negative span offset ([0, 0] vs [1, 0])",
            HistogramView {
                negative: BucketSideView {
                    span_offsets: &[1, 0],
                    ..negative
                },
                ..base
            },
        ),
        (
            "positive span lengths ([1, 1] vs [2, 0])",
            HistogramView {
                positive: BucketSideView {
                    span_lengths: &[2, 0],
                    ..positive
                },
                ..base
            },
        ),
        (
            "negative span lengths ([1, 1] vs [2, 0])",
            HistogramView {
                negative: BucketSideView {
                    span_lengths: &[2, 0],
                    ..negative
                },
                ..base
            },
        ),
        (
            "reset hint (Unknown vs CounterReset)",
            HistogramView {
                reset_hint: CounterResetHint::CounterReset,
                ..base
            },
        ),
        (
            "start timestamp (None vs Some(7))",
            HistogramView {
                start_timestamp: Some(7),
                ..base
            },
        ),
        (
            "custom values ([] vs [1.5])",
            HistogramView {
                custom_values: &[1.5],
                ..base
            },
        ),
    ];
    for (what, changed) in cases {
        assert!(
            merge_raw_identity(
                &schema,
                &[make(histogram_with(base)), make(histogram_with(changed))]
            )
            .is_err(),
            "two histograms differing only in {what} are a conflict, not a duplicate"
        );
    }
}

#[test]
fn rejects_empty_and_shape_mismatch() {
    assert!(merge_raw_identity(&schema(1), &[]).is_err());
    let valid = chunk(b"k", "v", vec![1], vec![vec![Some(1.)]]);
    assert!(merge_raw_identity(&schema(2), &[valid]).is_err());
    let malformed = RawSeriesChunk {
        identity: Buffer::from(b"k".to_vec()).into(),
        metric: Some(labels("v")),
        time: RawTimestamps::try_new(vec![1].into()).unwrap(),
        fields: SeriesFields::one(Samples::from_float(Float64Array::from(vec![
            Some(1.),
            Some(2.),
        ]))),
        is_last: false,
    };
    assert!(merge_raw_identity(&schema(1), &[malformed]).is_err());
}

#[test]
fn reservation_error_is_preserved() {
    let error = merge_raw_identity_charging(
        &schema(1),
        &[chunk(b"k", "v", vec![1], vec![vec![Some(1.)]])],
        &mut |_| {
            Err(datafusion::common::DataFusionError::Execution(
                "reservation refused".into(),
            ))
        },
        &mut |_| {},
    )
    .unwrap_err();
    assert!(matches!(
        error,
        datafusion::common::DataFusionError::Execution(_)
    ));
}

#[test]
fn merge_releases_transient_row_workspace() {
    let mut reserved = 0usize;
    let mut shrunk = 0usize;
    let result = merge_raw_identity_charging(
        &schema(1),
        &[
            chunk(b"k", "v", vec![1, 3], vec![vec![Some(1.), Some(3.)]]),
            chunk(b"k", "v", vec![1, 2], vec![vec![Some(1.), Some(2.)]]),
        ],
        &mut |bytes| {
            reserved = reserved.saturating_add(bytes);
            Ok(())
        },
        &mut |bytes| shrunk = shrunk.saturating_add(bytes),
    )
    .unwrap();
    assert_eq!(result.time.len(), 3);
    assert_eq!(shrunk, 2 * 4 * std::mem::size_of::<(i64, usize, usize)>());
    let retained = reserved - shrunk;
    assert!(retained < reserved);
    assert!(retained >= result.time.len() * std::mem::size_of::<i64>());
}

/// Stored series of one label set chain into one series; a timestamp several of them hold keeps
/// the sample of the smallest key whatever order the pieces arrived in, while two pieces of any one
/// key still have to agree.
#[test]
fn label_set_merge_keeps_the_smallest_key_at_a_shared_timestamp() {
    let schema = schema(1);
    let merge = |chunks: &mut Vec<RawSeriesChunk>| {
        merge_raw_label_set_charging(&schema, chunks, &mut |_| Ok(()), &mut |_| {})
    };
    let pieces = || {
        vec![
            chunk(
                b"b",
                "x",
                vec![1, 3, 4],
                vec![vec![Some(20.0), Some(40.0), Some(50.0)]],
            ),
            chunk(b"a", "x", vec![1, 2], vec![vec![Some(1.0), Some(2.0)]]),
        ]
    };
    for mut chunks in [pieces(), pieces().into_iter().rev().collect()] {
        let merged = merge(&mut chunks).unwrap();
        assert_eq!(merged.identity.primary_key().unwrap().as_slice(), b"a");
        assert_eq!(merged.time.as_buffer().as_ref(), &[1, 2, 3, 4]);
        assert_eq!(floats(&merged, 0), vec![1., 2., 40., 50.]);
    }

    let mut conflicting = vec![
        chunk(b"a", "x", vec![1], vec![vec![Some(1.0)]]),
        chunk(b"b", "x", vec![1], vec![vec![Some(9.0)]]),
        chunk(b"a", "x", vec![1], vec![vec![Some(2.0)]]),
    ];
    assert!(merge(&mut conflicting).is_err());

    // The pieces of a key that does not win still have to agree.
    let mut conflicting_loser = vec![
        chunk(b"a", "x", vec![1], vec![vec![Some(1.0)]]),
        chunk(b"b", "x", vec![1], vec![vec![Some(9.0)]]),
        chunk(b"b", "x", vec![1], vec![vec![Some(8.0)]]),
    ];
    assert!(merge(&mut conflicting_loser).is_err());

    let mut other_labels = vec![
        chunk(b"a", "x", vec![1], vec![vec![Some(1.0)]]),
        chunk(b"b", "y", vec![2], vec![vec![Some(2.0)]]),
    ];
    assert!(merge(&mut other_labels).is_err());
}

/// A stale marker of one stored series does not hide another series' sample at the same
/// timestamp, as the legacy range path filters stale markers before collapsing timestamps; a
/// timestamp every series marks stale stays stale.
#[test]
fn label_set_merge_prefers_a_live_sample_over_a_stale_marker() {
    let stale = f64::from_bits(PROMETHEUS_STALE_NAN_BITS);
    let schema = schema(2);
    let mut chunks = vec![
        chunk(
            b"a",
            "x",
            vec![1, 2],
            vec![vec![Some(1.0), Some(stale)], vec![Some(stale), Some(2.0)]],
        ),
        chunk(
            b"b",
            "x",
            vec![1, 2],
            vec![vec![Some(10.0), Some(stale)], vec![Some(11.0), Some(stale)]],
        ),
    ];
    let merged =
        merge_raw_label_set_charging(&schema, &mut chunks, &mut |_| Ok(()), &mut |_| {}).unwrap();
    assert_eq!(merged.identity.primary_key().unwrap().as_slice(), b"a");
    let bits = |field: usize| {
        floats(&merged, field)
            .into_iter()
            .map(f64::to_bits)
            .collect::<Vec<_>>()
    };
    // At 1 `a`'s row is stale through its second field, so `b`'s row wins; at 2 both are stale
    // and `a`'s marker is kept.
    assert_eq!(bits(0), vec![10f64.to_bits(), PROMETHEUS_STALE_NAN_BITS]);
    assert_eq!(bits(1), vec![11f64.to_bits(), 2f64.to_bits()]);
}
