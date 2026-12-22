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

use std::collections::VecDeque;
use std::pin::Pin;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Weak};
use std::task::{Context, Poll};

use api::v1::SemanticType;
use common_error::ext::{BoxedError, PlainError};
use common_error::status_code::StatusCode;
use common_query::series_frame::{label_decode_spec, pack_raw_series, unpack_raw_series};
use datatypes::arrow::array::{Array, Float64Array, UInt32Array};
use datatypes::arrow::buffer::{Buffer, ScalarBuffer};
use datatypes::data_type::ConcreteDataType;
use datatypes::prelude::Value;
use datatypes::schema::ColumnSchema;
use datatypes::series::frame::LabelDecodeSpec;
use datatypes::series::histogram::{
    BucketSideView, CounterResetHint, HistogramBatch, HistogramBatchBuilder, HistogramView,
};
use datatypes::series::raw::{RawSeriesChunk, RawTimestamps};
use datatypes::series::samples::{DenseSamplesRef, FieldSpec, Samples, SeriesFields, SeriesSchema};
use datatypes::series::time::{EvalGrid, GridSpec};
use datatypes::series::{Label, SeriesLabels, SeriesOrdering};
use futures::{Stream, StreamExt};
use mito_codec::row_converter::{
    DensePrimaryKeyCodec, PrimaryKeyCodec, SortField, SparsePrimaryKeyCodec,
};
use store_api::codec::PrimaryKeyEncoding;
use store_api::metadata::{ColumnMetadata, RegionMetadata, RegionMetadataBuilder};
use store_api::region_engine::{
    BoundTag, RawLabelSource, RawSeriesStream, SendableRawSeriesStream,
};
use store_api::storage::RegionId;
use store_api::storage::consts::ReservedColumnId;

use super::materialize_raw_labels;

fn metadata(encoding: PrimaryKeyEncoding) -> Arc<RegionMetadata> {
    let mut builder = RegionMetadataBuilder::new(RegionId::new(7, 1));
    for (id, name, ty, semantic_type) in [
        (
            0,
            "ts",
            ConcreteDataType::timestamp_millisecond_datatype(),
            SemanticType::Timestamp,
        ),
        (
            8,
            "zeta",
            ConcreteDataType::string_datatype(),
            SemanticType::Tag,
        ),
        (
            2,
            "private",
            ConcreteDataType::string_datatype(),
            SemanticType::Tag,
        ),
        (
            41,
            "alpha",
            ConcreteDataType::string_datatype(),
            SemanticType::Tag,
        ),
        (
            99,
            "value",
            ConcreteDataType::float64_datatype(),
            SemanticType::Field,
        ),
    ] {
        builder.push_column_metadata(ColumnMetadata {
            column_schema: ColumnSchema::new(name, ty, semantic_type != SemanticType::Timestamp),
            semantic_type,
            column_id: id,
        });
    }
    // Sparse primary keys must start with `(__table_id, __tsid)`, and every primary-key column id
    // must exist in the schema.
    let mut primary_key = vec![8, 2, 41];
    if encoding == PrimaryKeyEncoding::Sparse {
        builder.push_column_metadata(ColumnMetadata {
            column_schema: ColumnSchema::new(
                "__table_id",
                ConcreteDataType::uint32_datatype(),
                false,
            ),
            semantic_type: SemanticType::Tag,
            column_id: ReservedColumnId::table_id(),
        });
        builder.push_column_metadata(ColumnMetadata {
            column_schema: ColumnSchema::new("__tsid", ConcreteDataType::uint64_datatype(), false),
            semantic_type: SemanticType::Tag,
            column_id: ReservedColumnId::tsid(),
        });
        primary_key.insert(0, ReservedColumnId::tsid());
        primary_key.insert(0, ReservedColumnId::table_id());
    }
    builder.primary_key(primary_key);
    builder.primary_key_encoding(encoding);
    Arc::new(builder.build().unwrap())
}

fn source(encoding: PrimaryKeyEncoding) -> RawLabelSource {
    RawLabelSource::PrimaryKey {
        metric_name: Arc::from("requests_total"),
        physical_metadata: metadata(encoding),
        logical_tags: Arc::from([
            BoundTag {
                column_id: 8,
                name: Arc::from("zeta"),
            },
            BoundTag {
                column_id: 41,
                name: Arc::from("alpha"),
            },
        ]),
    }
}

fn metadata_of(source: &RawLabelSource) -> Weak<RegionMetadata> {
    let RawLabelSource::PrimaryKey {
        physical_metadata, ..
    } = source
    else {
        unreachable!()
    };
    Arc::downgrade(physical_metadata)
}

fn key(encoding: PrimaryKeyEncoding, values: &[(u32, Value)]) -> Buffer {
    let mut bytes = Vec::new();
    match encoding {
        PrimaryKeyEncoding::Dense => {
            let fields = values
                .iter()
                .map(|(id, value)| {
                    let data_type = if matches!(value, Value::Null) {
                        ConcreteDataType::string_datatype()
                    } else {
                        value.data_type()
                    };
                    (*id, SortField::new(data_type))
                })
                .collect();
            DensePrimaryKeyCodec::with_fields(fields)
                .encode_values(values, &mut bytes)
                .unwrap();
        }
        PrimaryKeyEncoding::Sparse => {
            let fields = values
                .iter()
                .map(|(id, _)| (*id, SortField::new(ConcreteDataType::string_datatype())))
                .collect();
            let codec = SparsePrimaryKeyCodec::with_fields(fields);
            codec.encode_internal(42, 9, &mut bytes).unwrap();
            codec.encode_values(values, &mut bytes).unwrap();
        }
    }
    Buffer::from(bytes)
}

fn schema() -> Arc<SeriesSchema> {
    schema_with_fields(&["value"])
}

fn schema_with_fields(names: &[&str]) -> Arc<SeriesSchema> {
    Arc::new(SeriesSchema {
        fields: names
            .iter()
            .map(|name| FieldSpec {
                name: Arc::from(*name),
            })
            .collect::<Vec<_>>()
            .into(),
        eval_grid: None,
    })
}

fn chunk(read_key: Buffer, metric: Option<SeriesLabels>, final_chunk: bool) -> RawSeriesChunk {
    let times = ScalarBuffer::from(vec![100, 200]);
    RawSeriesChunk::try_new(
        &schema(),
        read_key,
        metric,
        RawTimestamps::try_new(times).unwrap(),
        SeriesFields::one(Samples::from_float(Float64Array::from(vec![1.0, 2.0]))),
        final_chunk,
    )
    .unwrap()
}

struct MockStream {
    schema: Arc<SeriesSchema>,
    source: RawLabelSource,
    /// The label decode description this stream declares; a key-mode fake derives it from its
    /// binding, as a frame producer would write it into the schema.
    decode: Option<LabelDecodeSpec>,
    ordering: SeriesOrdering,
    items: VecDeque<Poll<Option<Result<RawSeriesChunk, BoxedError>>>>,
    polls: Arc<AtomicUsize>,
    drops: Arc<AtomicUsize>,
}

impl Stream for MockStream {
    type Item = Result<RawSeriesChunk, BoxedError>;

    fn poll_next(mut self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        self.polls.fetch_add(1, Ordering::SeqCst);
        self.items.pop_front().unwrap_or(Poll::Ready(None))
    }
}

impl RawSeriesStream for MockStream {
    fn schema(&self) -> &Arc<SeriesSchema> {
        &self.schema
    }
    fn label_source(&self) -> &RawLabelSource {
        &self.source
    }
    fn label_decode_spec(&self) -> Option<&LabelDecodeSpec> {
        self.decode.as_ref()
    }
    fn ordering(&self) -> SeriesOrdering {
        self.ordering
    }
}

impl Drop for MockStream {
    fn drop(&mut self) {
        self.drops.fetch_add(1, Ordering::SeqCst);
    }
}

fn mock_with(
    schema: Arc<SeriesSchema>,
    source: RawLabelSource,
    ordering: SeriesOrdering,
    items: Vec<Poll<Option<Result<RawSeriesChunk, BoxedError>>>>,
) -> (SendableRawSeriesStream, Arc<AtomicUsize>, Arc<AtomicUsize>) {
    let polls = Arc::new(AtomicUsize::new(0));
    let drops = Arc::new(AtomicUsize::new(0));
    let decode = label_decode_spec(&source);
    (
        Box::pin(MockStream {
            schema,
            source,
            decode,
            ordering,
            items: items.into(),
            polls: polls.clone(),
            drops: drops.clone(),
        }),
        polls,
        drops,
    )
}

fn mock(
    source: RawLabelSource,
    items: Vec<Poll<Option<Result<RawSeriesChunk, BoxedError>>>>,
) -> (SendableRawSeriesStream, Arc<AtomicUsize>, Arc<AtomicUsize>) {
    mock_with(schema(), source, SeriesOrdering::Contiguous, items)
}

fn histogram_batch() -> Arc<HistogramBatch> {
    let custom = [1.5, 4.5];
    let positive_offsets = [1];
    let positive_lengths = [2];
    let positive_buckets = [3.25, 7.5];
    let negative_offsets = [-2];
    let negative_lengths = [1];
    let negative_buckets = [0.75];
    let mut builder = HistogramBatchBuilder::new();
    for (sum, start_timestamp) in [(10.5, Some(-123)), (-9.5, Some(456)), (7.25, None)] {
        builder
            .push(HistogramView {
                schema: -7,
                zero_threshold: 0.125,
                sum,
                count: 17.25,
                zero_count: 2.5,
                reset_hint: CounterResetHint::Unrecognized(37),
                start_timestamp,
                custom_values: &custom,
                positive: BucketSideView {
                    span_offsets: &positive_offsets,
                    span_lengths: &positive_lengths,
                    buckets: &positive_buckets,
                },
                negative: BucketSideView {
                    span_offsets: &negative_offsets,
                    span_lengths: &negative_lengths,
                    buckets: &negative_buckets,
                },
            })
            .unwrap();
    }
    builder.finish().unwrap()
}

fn dense_key() -> Buffer {
    key(
        PrimaryKeyEncoding::Dense,
        &[
            (8, Value::String("last".into())),
            (2, Value::String("hidden".into())),
            (41, Value::String("first".into())),
        ],
    )
}

#[tokio::test]
async fn materializes_complete_labels_without_changing_raw_chunks() {
    let original_key = dense_key();
    let (raw, _, _) = mock(
        source(PrimaryKeyEncoding::Dense),
        vec![Poll::Ready(Some(Ok(chunk(
            original_key.clone(),
            None,
            true,
        ))))],
    );
    let mut output = materialize_raw_labels(raw).unwrap();
    assert_eq!(output.ordering(), SeriesOrdering::Contiguous);
    assert_eq!(output.schema().fields.len(), 1);
    let decoded = output.next().await.unwrap().unwrap();
    assert_eq!(decoded.identity.primary_key().unwrap(), &original_key);
    assert!(decoded.is_last);
    let metric = decoded.metric.unwrap();
    assert_eq!(metric.name(), Some("requests_total"));
    assert_eq!(metric.tags().len(), 2);
    assert_eq!(metric.get("alpha"), Some("first"));
    assert_eq!(metric.get("zeta"), Some("last"));
    let (raw, _, _) = mock(
        RawLabelSource::Explicit,
        vec![Poll::Ready(Some(Ok(chunk(
            Buffer::from(vec![1, 2]),
            Some(
                SeriesLabels::try_new(
                    None,
                    vec![Label {
                        name: Arc::from("x"),
                        value: Arc::from(""),
                    }],
                )
                .unwrap(),
            ),
            true,
        ))))],
    );
    let mut output = materialize_raw_labels(raw).unwrap();
    let decoded = output.next().await.unwrap().unwrap();
    let metric = decoded.metric.unwrap();
    assert_eq!(metric.name(), None);
    assert_eq!(metric.get("x"), Some(""));

    let explicit_metric = SeriesLabels::try_new(
        Some(Arc::from("explicit_metric")),
        vec![Label {
            name: Arc::from("host"),
            value: Arc::from("a"),
        }],
    )
    .unwrap();
    let (raw, _, _) = mock(
        RawLabelSource::Explicit,
        vec![Poll::Ready(Some(Ok(chunk(
            Buffer::from(vec![1]),
            Some(explicit_metric.clone()),
            true,
        ))))],
    );
    let mut output = materialize_raw_labels(raw).unwrap();
    assert_eq!(
        output.next().await.unwrap().unwrap().metric.unwrap(),
        explicit_metric
    );

    let read_key = key(
        PrimaryKeyEncoding::Dense,
        &[
            (8, Value::Null),
            (2, Value::String("hidden".into())),
            (41, Value::String("first".into())),
        ],
    );
    let (raw, _, _) = mock(
        source(PrimaryKeyEncoding::Dense),
        vec![Poll::Ready(Some(Ok(chunk(read_key, None, false))))],
    );
    let mut output = materialize_raw_labels(raw).unwrap();
    let metric = output.next().await.unwrap().unwrap().metric.unwrap();
    assert_eq!(metric.get("zeta"), None);
    assert_eq!(metric.get("alpha"), Some("first"));
    assert_eq!(metric.get("private"), None);

    let absent_key = key(
        PrimaryKeyEncoding::Sparse,
        &[(41, Value::String("present".into()))],
    );
    let empty_key = key(
        PrimaryKeyEncoding::Sparse,
        &[
            (8, Value::String("".into())),
            (41, Value::String("present".into())),
        ],
    );
    for (read_key, expected_zeta) in [(absent_key, None), (empty_key, Some(""))] {
        let (raw, _, _) = mock(
            source(PrimaryKeyEncoding::Sparse),
            vec![Poll::Ready(Some(Ok(chunk(read_key, None, true))))],
        );
        let mut output = materialize_raw_labels(raw).unwrap();
        let metric = output.next().await.unwrap().unwrap().metric.unwrap();
        assert_eq!(metric.get("zeta"), expected_zeta);
        assert_eq!(metric.get("alpha"), Some("present"));
    }
}

/// Materializing labels hands the time axis, the key and every field buffer on without copying.
#[tokio::test]
async fn materialize_moves_the_payload_without_copying() {
    let schema = schema_with_fields(&["float", "histogram"]);
    let times = ScalarBuffer::from(vec![11, 22, 33]);
    let floats = Float64Array::from(vec![Some(1.0), None, Some(-0.0)]);
    let indices = UInt32Array::from(vec![Some(0), Some(1), Some(0)]);
    let histograms = histogram_batch();
    let fields = SeriesFields::try_from_vec(vec![
        Samples::from_float(floats.clone()),
        Samples::try_from_histogram(indices.clone(), histograms.clone()).unwrap(),
    ])
    .unwrap();
    let payload_key = dense_key();
    let input_chunk = RawSeriesChunk::try_new(
        &schema,
        payload_key.clone(),
        None,
        RawTimestamps::try_new(times.clone()).unwrap(),
        fields,
        true,
    )
    .unwrap();
    let (raw, _, _) = mock_with(
        schema.clone(),
        source(PrimaryKeyEncoding::Dense),
        SeriesOrdering::KeyThenTime,
        vec![Poll::Ready(Some(Ok(input_chunk)))],
    );
    let mut output = materialize_raw_labels(raw).unwrap();
    assert!(Arc::ptr_eq(output.schema(), &schema));
    assert_eq!(output.ordering(), SeriesOrdering::KeyThenTime);
    assert!(matches!(output.label_source(), RawLabelSource::Explicit));
    let decoded = output.next().await.unwrap().unwrap();
    assert_eq!(decoded.time.as_buffer().as_ptr(), times.as_ptr());
    assert_eq!(
        decoded.identity.primary_key().unwrap().as_ptr(),
        payload_key.as_ptr()
    );
    let Some(DenseSamplesRef::Float(decoded_floats)) = decoded.fields.get(0).unwrap().dense()
    else {
        panic!("expected floats")
    };
    assert_eq!(decoded_floats.values().as_ptr(), floats.values().as_ptr());
    let Some(DenseSamplesRef::Histogram(decoded_histograms)) =
        decoded.fields.get(1).unwrap().dense()
    else {
        panic!("expected histograms")
    };
    assert_eq!(
        decoded_histograms.indices().values().as_ptr(),
        indices.values().as_ptr()
    );
    assert!(
        decoded_histograms
            .batch()
            .as_arrow()
            .to_data()
            .ptr_eq(&histograms.as_arrow().to_data())
    );
}

#[tokio::test]
async fn pending_is_not_spun_and_eof_drops_input() {
    let physical_metadata = metadata(PrimaryKeyEncoding::Dense);
    let metadata_weak = Arc::downgrade(&physical_metadata);
    let (raw, polls, drops) = mock(
        RawLabelSource::PrimaryKey {
            metric_name: Arc::from("m"),
            physical_metadata,
            logical_tags: Arc::from([]),
        },
        vec![Poll::Pending, Poll::Ready(None)],
    );
    let mut output = materialize_raw_labels(raw).unwrap();
    futures::future::poll_fn(|cx| match output.as_mut().poll_next(cx) {
        Poll::Pending => Poll::Ready(()),
        Poll::Ready(_) => panic!("one Pending input must not yield output"),
    })
    .await;
    assert_eq!(polls.load(Ordering::SeqCst), 1);
    assert_eq!(drops.load(Ordering::SeqCst), 0);
    assert!(output.next().await.is_none());
    assert_eq!(drops.load(Ordering::SeqCst), 1);
    assert!(metadata_weak.upgrade().is_none());
    assert!(output.next().await.is_none());
    assert_eq!(polls.load(Ordering::SeqCst), 2);
}

#[tokio::test]
async fn upstream_error_and_decode_error_drop_source_terminally() {
    let upstream = BoxedError::new(PlainError::new(
        "upstream".to_string(),
        StatusCode::Internal,
    ));
    let physical_metadata = metadata(PrimaryKeyEncoding::Dense);
    let metadata_weak = Arc::downgrade(&physical_metadata);
    let (raw, polls, drops) = mock(
        RawLabelSource::PrimaryKey {
            metric_name: Arc::from("m"),
            physical_metadata,
            logical_tags: Arc::from([]),
        },
        vec![Poll::Ready(Some(Err(upstream)))],
    );
    let mut output = materialize_raw_labels(raw).unwrap();
    assert!(output.next().await.unwrap().is_err());
    assert_eq!(drops.load(Ordering::SeqCst), 1);
    assert!(metadata_weak.upgrade().is_none());
    assert!(output.next().await.is_none());
    assert_eq!(polls.load(Ordering::SeqCst), 1);

    let physical_metadata = metadata(PrimaryKeyEncoding::Dense);
    let metadata_weak = Arc::downgrade(&physical_metadata);
    let (raw, polls, drops) = mock(
        RawLabelSource::PrimaryKey {
            metric_name: Arc::from("m"),
            physical_metadata,
            logical_tags: Arc::from([]),
        },
        vec![Poll::Ready(Some(Ok(chunk(
            Buffer::from(vec![0xff]),
            None,
            false,
        ))))],
    );
    let mut output = materialize_raw_labels(raw).unwrap();
    assert!(output.next().await.unwrap().is_err());
    assert_eq!(drops.load(Ordering::SeqCst), 1);
    assert!(metadata_weak.upgrade().is_none());
    assert!(output.next().await.is_none());
    assert_eq!(polls.load(Ordering::SeqCst), 1);

    let upstream = BoxedError::new(PlainError::new(
        "after chunk".to_string(),
        StatusCode::Internal,
    ));
    let (raw, polls, drops) = mock(
        RawLabelSource::Explicit,
        vec![
            Poll::Ready(Some(Ok(chunk(
                Buffer::from(vec![3]),
                Some(SeriesLabels::try_new(None, vec![]).unwrap()),
                false,
            )))),
            Poll::Ready(Some(Err(upstream))),
            Poll::Ready(Some(Ok(chunk(
                Buffer::from(vec![4]),
                Some(SeriesLabels::try_new(None, vec![]).unwrap()),
                true,
            )))),
        ],
    );
    let mut output = materialize_raw_labels(raw).unwrap();
    assert!(output.next().await.unwrap().is_ok());
    assert!(output.next().await.unwrap().is_err());
    assert_eq!(polls.load(Ordering::SeqCst), 2);
    assert_eq!(drops.load(Ordering::SeqCst), 1);
    assert!(output.next().await.is_none());
    assert_eq!(polls.load(Ordering::SeqCst), 2);
}

#[tokio::test]
async fn cancellation_drops_owned_raw_stream_before_and_after_output() {
    let physical_metadata = metadata(PrimaryKeyEncoding::Dense);
    let metadata_weak = Arc::downgrade(&physical_metadata);
    let (raw, _, drops) = mock(
        RawLabelSource::PrimaryKey {
            metric_name: Arc::from("m"),
            physical_metadata,
            logical_tags: Arc::from([]),
        },
        vec![Poll::Pending],
    );
    let output = materialize_raw_labels(raw).unwrap();
    drop(output);
    assert_eq!(drops.load(Ordering::SeqCst), 1);
    assert!(metadata_weak.upgrade().is_none());

    let binding = source(PrimaryKeyEncoding::Dense);
    let metadata_weak = metadata_of(&binding);
    let (raw, _, drops) = mock(
        binding,
        vec![Poll::Ready(Some(Ok(chunk(dense_key(), None, false))))],
    );
    let mut output = materialize_raw_labels(raw).unwrap();
    assert!(output.next().await.unwrap().is_ok());
    assert_eq!(drops.load(Ordering::SeqCst), 0);
    assert!(metadata_weak.upgrade().is_some());
    drop(output);
    assert_eq!(drops.load(Ordering::SeqCst), 1);
    assert!(metadata_weak.upgrade().is_none());
}

#[tokio::test]
async fn constructor_and_mode_errors_drop_input_without_polling_ahead() {
    let polls = Arc::new(AtomicUsize::new(0));
    let drops = Arc::new(AtomicUsize::new(0));
    let invalid_schemas = [
        Arc::new(SeriesSchema {
            fields: Arc::from([]),
            eval_grid: None,
        }),
        Arc::new(SeriesSchema {
            fields: schema().fields.clone(),
            eval_grid: Some(Arc::new(
                EvalGrid::try_new(GridSpec::try_new(10, 5, 2).unwrap()).unwrap(),
            )),
        }),
    ];
    for invalid_schema in invalid_schemas {
        let raw: SendableRawSeriesStream = Box::pin(MockStream {
            schema: invalid_schema,
            source: RawLabelSource::Explicit,
            decode: None,
            ordering: SeriesOrdering::Contiguous,
            items: VecDeque::new(),
            polls: polls.clone(),
            drops: drops.clone(),
        });
        assert!(materialize_raw_labels(raw).is_err());
    }
    assert_eq!(drops.load(Ordering::SeqCst), 2);
    assert_eq!(polls.load(Ordering::SeqCst), 0);

    for bindings in [
        vec![BoundTag {
            column_id: 8,
            name: Arc::from("wrong"),
        }],
        vec![
            BoundTag {
                column_id: 8,
                name: Arc::from("same"),
            },
            BoundTag {
                column_id: 41,
                name: Arc::from("same"),
            },
        ],
    ] {
        let invalid_source = RawLabelSource::PrimaryKey {
            metric_name: Arc::from("m"),
            physical_metadata: metadata(PrimaryKeyEncoding::Dense),
            logical_tags: bindings.into(),
        };
        let (raw, polls, drops) = mock(invalid_source, vec![]);
        assert!(materialize_raw_labels(raw).is_err());
        assert_eq!(drops.load(Ordering::SeqCst), 1);
        assert_eq!(polls.load(Ordering::SeqCst), 0);
    }

    let malformed_shape = RawSeriesChunk {
        identity: Buffer::from(vec![1]).into(),
        metric: Some(SeriesLabels::try_new(None, vec![]).unwrap()),
        time: RawTimestamps::try_new(ScalarBuffer::from(vec![100, 200])).unwrap(),
        fields: SeriesFields::one(Samples::from_float(Float64Array::from(vec![1.0]))),
        is_last: false,
    };
    let malformed_empty_time = RawSeriesChunk {
        identity: Buffer::from(vec![2]).into(),
        metric: Some(SeriesLabels::try_new(None, vec![]).unwrap()),
        time: RawTimestamps::try_new(ScalarBuffer::from(Vec::<i64>::new())).unwrap(),
        fields: SeriesFields::one(Samples::from_float(Float64Array::from(Vec::<f64>::new()))),
        is_last: false,
    };
    for malformed in [malformed_shape, malformed_empty_time] {
        let (raw, polls, drops) = mock(
            RawLabelSource::Explicit,
            vec![Poll::Ready(Some(Ok(malformed))), Poll::Ready(None)],
        );
        let mut output = materialize_raw_labels(raw).unwrap();
        assert!(output.next().await.unwrap().is_err());
        assert_eq!(drops.load(Ordering::SeqCst), 1);
        assert_eq!(polls.load(Ordering::SeqCst), 1);
        assert!(output.next().await.is_none());
        assert_eq!(polls.load(Ordering::SeqCst), 1);
    }

    for (binding, metric) in [
        (
            source(PrimaryKeyEncoding::Dense),
            Some(SeriesLabels::try_new(None, vec![]).unwrap()),
        ),
        (RawLabelSource::Explicit, None),
    ] {
        let (raw, polls, drops) = mock(
            binding,
            vec![Poll::Ready(Some(Ok(chunk(dense_key(), metric, false))))],
        );
        let mut output = materialize_raw_labels(raw).unwrap();
        assert!(output.next().await.unwrap().is_err());
        assert_eq!(drops.load(Ordering::SeqCst), 1);
        assert_eq!(polls.load(Ordering::SeqCst), 1);
        assert!(output.next().await.is_none());
        assert_eq!(polls.load(Ordering::SeqCst), 1);
    }
}

#[tokio::test]
async fn preserves_split_keys_and_finality() {
    let first_key = key(
        PrimaryKeyEncoding::Sparse,
        &[
            (8, Value::String("z".into())),
            (2, Value::String("secret".into())),
            (41, Value::String("a".into())),
        ],
    );
    let second_key = key(
        PrimaryKeyEncoding::Sparse,
        &[
            (8, Value::String("y".into())),
            (2, Value::String("secret".into())),
            (41, Value::String("b".into())),
        ],
    );
    let later_times = RawTimestamps::try_new(ScalarBuffer::from(vec![300, 400])).unwrap();
    let later_chunk = RawSeriesChunk::try_new(
        &schema(),
        first_key.clone(),
        None,
        later_times,
        SeriesFields::one(Samples::from_float(Float64Array::from(vec![3.0, 4.0]))),
        true,
    )
    .unwrap();
    let (raw, _, _) = mock(
        source(PrimaryKeyEncoding::Sparse),
        vec![
            Poll::Ready(Some(Ok(chunk(first_key.clone(), None, false)))),
            Poll::Ready(Some(Ok(later_chunk))),
            Poll::Ready(Some(Ok(chunk(second_key.clone(), None, true)))),
        ],
    );
    let mut output = materialize_raw_labels(raw).unwrap();
    let first = output.next().await.unwrap().unwrap();
    let second = output.next().await.unwrap().unwrap();
    let third = output.next().await.unwrap().unwrap();
    assert_eq!(first.identity.primary_key().unwrap(), &first_key);
    assert_eq!(second.identity.primary_key().unwrap(), &first_key);
    assert_eq!(third.identity.primary_key().unwrap(), &second_key);
    assert_eq!(first.time.as_buffer().as_ref(), &[100, 200]);
    assert_eq!(second.time.as_buffer().as_ref(), &[300, 400]);
    assert_eq!(second.metric.as_ref().unwrap().get("zeta"), Some("z"));
    assert!(!first.is_last);
    assert!(second.is_last);
    assert!(third.is_last);
    assert_eq!(first.metric.as_ref().unwrap().get("alpha"), Some("a"));
    assert_eq!(third.metric.as_ref().unwrap().get("alpha"), Some("b"));
    assert!(output.next().await.is_none());
}

#[tokio::test]
async fn sparse_unknown_id_fails_all_and_drops_source() {
    let mut bytes = Vec::new();
    let codec = SparsePrimaryKeyCodec::schemaless();
    codec.encode_internal(42, 9, &mut bytes).unwrap();
    codec
        .encode_raw_tag_value(
            [
                (41, b"first".as_slice()),
                (2, b"hidden".as_slice()),
                (8, b"last".as_slice()),
                (90, b"unknown".as_slice()),
            ]
            .into_iter(),
            &mut bytes,
        )
        .unwrap();
    let binding = source(PrimaryKeyEncoding::Sparse);
    let metadata_weak = metadata_of(&binding);
    let (raw, polls, drops) = mock(
        binding,
        vec![Poll::Ready(Some(Ok(chunk(
            Buffer::from(bytes),
            None,
            true,
        ))))],
    );
    let mut output = materialize_raw_labels(raw).unwrap();
    assert!(output.next().await.unwrap().is_err());
    assert_eq!(drops.load(Ordering::SeqCst), 1);
    assert!(metadata_weak.upgrade().is_none());
    assert_eq!(polls.load(Ordering::SeqCst), 1);
    assert!(output.next().await.is_none());
    assert_eq!(polls.load(Ordering::SeqCst), 1);
}

/// The label decode description travels in the frame schema, so a consumer holding only the frame
/// decodes labels without a binding.
#[tokio::test]
async fn materializes_labels_from_a_frame_with_no_supplied_binding() {
    for encoding in [PrimaryKeyEncoding::Dense, PrimaryKeyEncoding::Sparse] {
        let binding = source(encoding);
        let description =
            label_decode_spec(&binding).expect("a primary-key binding describes its key");
        let read_key = key(
            encoding,
            &[
                (8, Value::String("last".into())),
                (2, Value::String("hidden".into())),
                (41, Value::String("first".into())),
            ],
        );
        let (raw, _, _) = mock(
            binding,
            vec![Poll::Ready(Some(Ok(chunk(read_key.clone(), None, true))))],
        );
        let framed = pack_raw_series(raw).unwrap();
        assert_eq!(
            datatypes::series::frame::series_frame_label_decode(framed.schema().as_ref()).unwrap(),
            Some(description.clone()),
            "{encoding:?}: the frame schema is the producer's only label statement"
        );

        let framed = unpack_raw_series(framed, None).unwrap();
        assert_eq!(
            framed.label_decode_spec(),
            Some(&description),
            "{encoding:?}: the parsed description survives unpacking without a binding"
        );
        assert!(
            !matches!(framed.label_source(), RawLabelSource::PrimaryKey { .. }),
            "{encoding:?}: no physical region key layout was supplied"
        );

        let mut output = materialize_raw_labels(framed).unwrap();
        let materialized = output.next().await.unwrap().unwrap();
        assert_eq!(materialized.identity.primary_key().unwrap(), &read_key);
        let metric = materialized
            .metric
            .expect("labels were materialized from the frame description");
        assert_eq!(metric.name(), Some("requests_total"));
        assert_eq!(metric.get("zeta"), Some("last"));
        assert_eq!(metric.get("alpha"), Some("first"));
        assert_eq!(metric.get("private"), None);
        assert_eq!(metric.tags().len(), 2);
        assert!(output.next().await.is_none());
    }
}
