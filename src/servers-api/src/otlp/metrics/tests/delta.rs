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

use otel_arrow_rust::proto::opentelemetry::common::v1::InstrumentationScope;

use super::*;

fn table_rows<'a>(request: &'a RowInsertRequests, table: &str) -> &'a api::v1::Rows {
    request
        .inserts
        .iter()
        .find(|insert| insert.table_name == table)
        .unwrap_or_else(|| panic!("missing table {table}"))
        .rows
        .as_ref()
        .unwrap()
}

fn column_index(rows: &api::v1::Rows, column: &str) -> usize {
    rows.schema
        .iter()
        .position(|schema| schema.column_name == column)
        .unwrap_or_else(|| panic!("missing column {column}"))
}

#[test]
fn test_raw_delta_sum_identity_and_stale_marker() {
    set_default_prefix(Some("custom")).unwrap();
    assert_eq!(
        OTLP_AGGREGATION_TEMPORALITY_LABEL,
        "otlp_aggregation_temporality"
    );

    let points = vec![
        NumberDataPoint {
            attributes: vec![keyvalue("host", "a")],
            time_unix_nano: 1_000_000,
            value: Some(Value::AsInt(10)),
            ..Default::default()
        },
        NumberDataPoint {
            attributes: vec![keyvalue("host", "a")],
            time_unix_nano: 2_000_000,
            value: Some(Value::AsDouble(20.5)),
            ..Default::default()
        },
        NumberDataPoint {
            attributes: vec![keyvalue("host", "a")],
            time_unix_nano: 3_000_000,
            value: Some(Value::AsDouble(99.0)),
            flags: DataPointFlags::NoRecordedValueMask as u32,
            ..Default::default()
        },
    ];
    let metric = Metric {
        name: "requests".to_string(),
        data: Some(metric::Data::Sum(Sum {
            data_points: points,
            aggregation_temporality: AggregationTemporality::Delta as i32,
            is_monotonic: true,
        })),
        ..Default::default()
    };
    let conversion =
        to_grpc_insert_requests(metrics_request(vec![metric]), &mut OtlpMetricCtx::default())
            .unwrap();

    assert_eq!(3, conversion.outcome.accepted_data_points);
    assert_eq!(0, conversion.outcome.rejected_data_points);
    let rows = table_rows(&conversion.requests, "requests_total");
    let value = column_index(rows, greptime_value());
    let temporality = column_index(rows, OTLP_AGGREGATION_TEMPORALITY_LABEL);
    let host = column_index(rows, "host");
    let values = rows
        .rows
        .iter()
        .map(|row| row.values[value].value_data.as_ref().unwrap())
        .collect::<Vec<_>>();
    assert_eq!(Some(&ValueData::F64Value(10.0)), values.first().copied());
    assert_eq!(Some(&ValueData::F64Value(20.5)), values.get(1).copied());
    let ValueData::F64Value(stale) = values[2] else {
        panic!("expected stale float")
    };
    assert_eq!(PROMETHEUS_STALE_NAN_BITS, stale.to_bits());
    for row in &rows.rows {
        assert_eq!(
            Some(&ValueData::StringValue(
                GREPTIME_TEMPORALITY_DELTA.to_string()
            )),
            row.values[temporality].value_data.as_ref()
        );
        assert_eq!(
            Some(&ValueData::StringValue("a".to_string())),
            row.values[host].value_data.as_ref()
        );
    }

    for temporality in [
        AggregationTemporality::Cumulative as i32,
        AggregationTemporality::Unspecified as i32,
    ] {
        let metric = Metric {
            name: format!("sum_{temporality}"),
            data: Some(metric::Data::Sum(Sum {
                data_points: vec![NumberDataPoint::default()],
                aggregation_temporality: temporality,
                ..Default::default()
            })),
            ..Default::default()
        };
        let conversion =
            to_grpc_insert_requests(metrics_request(vec![metric]), &mut OtlpMetricCtx::default())
                .unwrap();
        assert!(
            conversion.requests.inserts[0]
                .rows
                .as_ref()
                .unwrap()
                .schema
                .iter()
                .all(|column| column.column_name != OTLP_AGGREGATION_TEMPORALITY_LABEL)
        );
    }
}

#[test]
fn test_delta_histogram_partial_rejection_and_inline_tombstone() {
    let valid = HistogramDataPoint {
        time_unix_nano: 1_000_000,
        count: 10,
        sum: Some(12.0),
        bucket_counts: vec![2, 3, 5],
        explicit_bounds: vec![1.0, 2.0],
        ..Default::default()
    };
    let malformed = HistogramDataPoint {
        time_unix_nano: 2_000_000,
        count: 10,
        bucket_counts: vec![10],
        explicit_bounds: vec![1.0, 2.0],
        ..Default::default()
    };
    let tombstone = HistogramDataPoint {
        time_unix_nano: 3_000_000,
        count: u64::MAX,
        sum: Some(99.0),
        bucket_counts: vec![u64::MAX, 1],
        explicit_bounds: vec![3.0, 2.0],
        flags: DataPointFlags::NoRecordedValueMask as u32,
        ..Default::default()
    };
    let metric = Metric {
        name: "latency".to_string(),
        data: Some(metric::Data::Histogram(Histogram {
            data_points: vec![valid, malformed, tombstone],
            aggregation_temporality: AggregationTemporality::Delta as i32,
        })),
        ..Default::default()
    };
    let conversion =
        to_grpc_insert_requests(metrics_request(vec![metric]), &mut OtlpMetricCtx::default())
            .unwrap();

    assert_eq!(2, conversion.outcome.accepted_data_points);
    assert_eq!(1, conversion.outcome.rejected_data_points);
    assert!(
        conversion
            .outcome
            .error_message
            .unwrap()
            .contains("bucket_counts length")
    );
    let buckets = table_rows(&conversion.requests, "latency_bucket");
    assert_eq!(6, buckets.rows.len());
    let value = column_index(buckets, greptime_value());
    let le = column_index(buckets, HISTOGRAM_LE_COLUMN);
    let temporality = column_index(buckets, OTLP_AGGREGATION_TEMPORALITY_LABEL);
    let ordinary = buckets.rows[..3]
        .iter()
        .map(|row| row.values[value].value_data.clone())
        .collect::<Vec<_>>();
    assert_eq!(
        vec![
            Some(ValueData::F64Value(2.0)),
            Some(ValueData::F64Value(5.0)),
            Some(ValueData::F64Value(10.0)),
        ],
        ordinary
    );
    let tombstone_bounds = buckets.rows[3..]
        .iter()
        .map(|row| row.values[le].value_data.clone())
        .collect::<Vec<_>>();
    assert_eq!(
        vec![
            Some(ValueData::StringValue("3".to_string())),
            Some(ValueData::StringValue("2".to_string())),
            Some(ValueData::StringValue("inf".to_string())),
        ],
        tombstone_bounds
    );
    for row in &buckets.rows {
        assert_eq!(
            Some(&ValueData::StringValue(
                GREPTIME_TEMPORALITY_DELTA.to_string()
            )),
            row.values[temporality].value_data.as_ref()
        );
    }
    for row in &buckets.rows[3..] {
        let Some(ValueData::F64Value(value)) = row.values[value].value_data else {
            panic!("expected stale float")
        };
        assert_eq!(PROMETHEUS_STALE_NAN_BITS, value.to_bits());
    }
    for table in ["latency_sum", "latency_count"] {
        let rows = table_rows(&conversion.requests, table);
        assert_eq!(2, rows.rows.len());
        let value = column_index(rows, greptime_value());
        let Some(ValueData::F64Value(stale)) = rows.rows[1].values[value].value_data else {
            panic!("expected stale float")
        };
        assert_eq!(PROMETHEUS_STALE_NAN_BITS, stale.to_bits());
    }
}

#[test]
fn test_histogram_validation_preserves_supported_siblings() {
    for temporality in [
        AggregationTemporality::Delta,
        AggregationTemporality::Cumulative,
    ] {
        let overflow = HistogramDataPoint {
            count: u64::MAX,
            bucket_counts: vec![u64::MAX, 1],
            explicit_bounds: vec![1.0],
            ..Default::default()
        };
        let count_only = HistogramDataPoint {
            count: 2,
            sum: Some(3.0),
            ..Default::default()
        };
        let metric = Metric {
            name: format!("hist_{temporality:?}"),
            data: Some(metric::Data::Histogram(Histogram {
                data_points: vec![overflow, count_only],
                aggregation_temporality: temporality as i32,
            })),
            ..Default::default()
        };
        let conversion =
            to_grpc_insert_requests(metrics_request(vec![metric]), &mut OtlpMetricCtx::default())
                .unwrap();
        assert_eq!(1, conversion.outcome.accepted_data_points);
        assert_eq!(1, conversion.outcome.rejected_data_points);
        assert!(
            conversion
                .outcome
                .error_message
                .unwrap()
                .contains("overflows u64")
        );
        let count = conversion
            .requests
            .inserts
            .iter()
            .find(|insert| insert.table_name.ends_with(COUNT_TABLE_SUFFIX))
            .unwrap()
            .rows
            .as_ref()
            .unwrap();
        assert_eq!(1, count.rows.len());

        let buckets = conversion
            .requests
            .inserts
            .iter()
            .find(|insert| insert.table_name.ends_with(BUCKET_TABLE_SUFFIX))
            .unwrap()
            .rows
            .as_ref()
            .unwrap();
        assert_eq!(1, buckets.rows.len());
        let le = column_index(buckets, HISTOGRAM_LE_COLUMN);
        let value = column_index(buckets, greptime_value());
        assert_eq!(
            Some(&ValueData::StringValue("inf".to_string())),
            buckets.rows[0].values[le].value_data.as_ref()
        );
        assert_eq!(
            Some(&ValueData::F64Value(2.0)),
            buckets.rows[0].values[value].value_data.as_ref()
        );
    }
}

#[test]
fn test_reserved_temporality_label_uses_final_persisted_key() {
    set_default_prefix(Some("custom")).unwrap();

    let gauge = |attributes: Vec<KeyValue>| Metric {
        name: "gauge".to_string(),
        data: Some(metric::Data::Gauge(Gauge {
            data_points: vec![NumberDataPoint {
                attributes,
                ..Default::default()
            }],
        })),
        ..Default::default()
    };
    let conversion = to_grpc_insert_requests(
        metrics_request(vec![gauge(vec![keyvalue(
            OTLP_AGGREGATION_TEMPORALITY_LABEL,
            "user",
        )])]),
        &mut OtlpMetricCtx::default(),
    )
    .unwrap();
    assert_eq!(conversion.outcome.rejected_data_points, 1);
    assert_eq!(conversion.outcome.accepted_data_points, 0);

    let mut request = metrics_request(vec![gauge(vec![])]);
    request.resource_metrics[0].scope_metrics[0].scope = Some(InstrumentationScope {
        attributes: vec![keyvalue(OTLP_AGGREGATION_TEMPORALITY_LABEL, "safe")],
        ..Default::default()
    });
    let mut ctx = OtlpMetricCtx {
        promote_scope_attrs: true,
        ..Default::default()
    };
    let conversion = to_grpc_insert_requests(request, &mut ctx).unwrap();
    assert!(
        column_names(&conversion.requests, "gauge").contains(&format!(
            "otel_scope_{}",
            OTLP_AGGREGATION_TEMPORALITY_LABEL
        ))
    );
}

#[test]
fn test_histogram_semantics_follow_only_emitted_rows() {
    let cumulative = histogram_metric("latency");
    let mut delta = histogram_metric("latency");
    let Some(metric::Data::Histogram(histogram)) = delta.data.as_mut() else {
        unreachable!()
    };
    histogram.aggregation_temporality = AggregationTemporality::Delta as i32;

    let conversion = to_grpc_insert_requests(
        metrics_request(vec![cumulative.clone(), delta.clone()]),
        &mut OtlpMetricCtx::default(),
    )
    .unwrap();
    let semantics = decode(&conversion.semantic_index);
    for table in ["latency_bucket", "latency_sum", "latency_count"] {
        assert_eq!(
            Some("mixed"),
            semantics[table]
                .get(SEMANTIC_METRIC_TEMPORALITY)
                .map(String::as_str)
        );
    }

    let Some(metric::Data::Histogram(histogram)) = delta.data.as_mut() else {
        unreachable!()
    };
    histogram.data_points[0].explicit_bounds = vec![1.0];
    let conversion = to_grpc_insert_requests(
        metrics_request(vec![cumulative, delta]),
        &mut OtlpMetricCtx::default(),
    )
    .unwrap();
    assert_eq!(1, conversion.outcome.rejected_data_points);
    let semantics = decode(&conversion.semantic_index);
    for table in ["latency_bucket", "latency_sum", "latency_count"] {
        assert_eq!(
            Some(METRIC_TEMPORALITY_CUMULATIVE),
            semantics[table]
                .get(SEMANTIC_METRIC_TEMPORALITY)
                .map(String::as_str)
        );
    }
}

#[test]
fn test_shared_metric_metadata_follows_surviving_outputs() {
    let mut metric = histogram_metric("latency");
    let Some(metric::Data::Histogram(histogram)) = metric.data.as_mut() else {
        unreachable!()
    };
    let with_sum = histogram.data_points[0].clone();
    histogram.data_points[0].sum = None;
    histogram.data_points.push(with_sum);
    for (rejections, has_sum) in [
        (vec![None, Some("rejected sum".into())], false),
        (vec![Some("rejected first point".into()), None], true),
        (vec![None, None], true),
    ] {
        let prepared = prepare_metrics(
            metrics_request(vec![metric.clone()]),
            &mut OtlpMetricCtx::default(),
        )
        .unwrap();
        let conversion = prepared.finish(rejections, &Default::default()).unwrap();
        let semantics = decode(&conversion.semantic_index);
        assert_eq!(semantics.contains_key("latency_sum"), has_sum);
        for table in ["latency_count", "latency_bucket"] {
            assert_eq!(
                semantics[table][SEMANTIC_METRIC_TEMPORALITY],
                METRIC_TEMPORALITY_CUMULATIVE
            );
        }
    }
}

#[test]
fn test_delta_exponential_interval_encoding() {
    use common_query::native_histogram::{COUNT_I64_FIELD, RESET_HINT_FIELD, SUM_FIELD};
    use common_query::prelude::greptime_native_histogram;

    for with_metric_engine in [false, true] {
        let count = (1u64 << 53) + 1;
        let point = ExponentialHistogramDataPoint {
            start_time_unix_nano: 1_000_000_123,
            time_unix_nano: 2_000_000_987,
            count,
            zero_count: count,
            sum: Some(12.0),
            zero_threshold: 0.1,
            ..Default::default()
        };
        let mut stale = point.clone();
        stale.flags = DataPointFlags::NoRecordedValueMask as u32;
        let conversion = to_grpc_insert_requests(
            metrics_request(vec![exponential_metric(
                "interval",
                vec![point, stale],
                AggregationTemporality::Delta,
            )]),
            &mut OtlpMetricCtx {
                with_metric_engine,
                ..Default::default()
            },
        )
        .unwrap();
        assert_eq!(conversion.outcome.accepted_data_points, 2);
        assert_eq!(conversion.outcome.rejected_data_points, 0);
        let rows = table_rows(&conversion.requests, "interval");
        let field = column_index(rows, greptime_native_histogram());
        let tag = column_index(rows, OTLP_AGGREGATION_TEMPORALITY_LABEL);
        let ts = column_index(rows, greptime_timestamp());
        assert_eq!(
            rows.schema[ts].datatype,
            if with_metric_engine {
                ColumnDataType::TimestampNanosecond
            } else {
                ColumnDataType::TimestampMillisecond
            } as i32
        );
        for row in &rows.rows {
            assert_eq!(
                row.values[tag].value_data,
                Some(ValueData::StringValue("delta".into()))
            );
            assert_eq!(
                native_field(
                    row.values[field].value_data.as_ref().unwrap(),
                    RESET_HINT_FIELD
                ),
                Some(ValueData::I32Value(ResetHint::Gauge as i32))
            );
        }
        assert_eq!(
            native_field(
                rows.rows[0].values[field].value_data.as_ref().unwrap(),
                COUNT_I64_FIELD
            ),
            Some(ValueData::I64Value(count as i64))
        );
        let Some(ValueData::F64Value(stale)) = native_field(
            rows.rows[1].values[field].value_data.as_ref().unwrap(),
            SUM_FIELD,
        ) else {
            panic!("missing sum")
        };
        assert_eq!(stale.to_bits(), PROMETHEUS_STALE_NAN_BITS);
    }
}

fn gauge(name: &str) -> Metric {
    Metric {
        name: name.into(),
        data: Some(metric::Data::Gauge(Gauge {
            data_points: vec![NumberDataPoint {
                value: Some(Value::AsDouble(7.0)),
                ..Default::default()
            }],
        })),
        ..Default::default()
    }
}

#[test]
fn test_shared_schemas_preserve_source_order_and_omissions() {
    let mut metric = gauge("ordered");
    let Some(metric::Data::Gauge(data)) = &mut metric.data else {
        unreachable!()
    };
    data.data_points = [
        keyvalue("a", "first"),
        keyvalue("b", "second"),
        keyvalue("a", "third"),
        KeyValue {
            key: "a".into(),
            value: None,
        },
        keyvalue("a", "fifth"),
        keyvalue("a", "sixth"),
    ]
    .into_iter()
    .enumerate()
    .map(|(index, attribute)| NumberDataPoint {
        attributes: vec![attribute],
        time_unix_nano: (index as u64 + 1) * 1_000_000,
        value: (index != 5).then_some(Value::AsDouble(index as f64)),
        ..Default::default()
    })
    .collect();
    for reject_first in [false, true] {
        let prepared = prepare_metrics(
            metrics_request(vec![metric.clone()]),
            &mut OtlpMetricCtx::default(),
        )
        .unwrap();
        assert_eq!(prepared.num_points(), 6);
        // The fourth point omits a, even though its raw attribute key is unchanged.
        assert_eq!(prepared.requests.len(), 4);
        assert!(
            prepared
                .requests
                .last()
                .unwrap()
                .rows
                .as_ref()
                .unwrap()
                .schema
                .iter()
                .all(|column| column.column_name != greptime_value())
        );
        let mut rejections = vec![None; 6];
        if reject_first {
            rejections[0] = Some("rejected first point".into());
        }
        let conversion = prepared.finish(rejections, &Default::default()).unwrap();
        let rows = table_rows(&conversion.requests, "ordered");
        let a = column_index(rows, "a");
        let b = column_index(rows, "b");
        assert_eq!(b < a, reject_first);
        let value = column_index(rows, greptime_value());
        let timestamp = column_index(rows, greptime_timestamp());
        for (index, row) in (usize::from(reject_first)..6).zip(&rows.rows) {
            assert_eq!(
                row.values[value].value_data,
                (index != 5).then_some(ValueData::F64Value(index as f64))
            );
            assert_eq!(
                row.values[timestamp].value_data,
                Some(ValueData::TimestampMillisecondValue(index as i64 + 1))
            );
            assert_eq!(
                row.values[a].value_data.is_some(),
                matches!(index, 0 | 2 | 4 | 5)
            );
            assert_eq!(row.values[b].value_data.is_some(), index == 1);
        }
        assert_eq!(rows.rows.len(), 6 - usize::from(reject_first));
    }
}

#[test]
fn test_reused_number_layouts_preserve_omitted_and_stale_values() {
    let points: Vec<_> = [false, true, false, true, false]
        .into_iter()
        .enumerate()
        .map(|(index, stale)| NumberDataPoint {
            attributes: vec![keyvalue("host", "a")],
            time_unix_nano: (index as u64 + 1) * 1_000_000,
            flags: if stale {
                DataPointFlags::NoRecordedValueMask as u32
            } else {
                0
            },
            ..Default::default()
        })
        .collect();
    for data in [
        metric::Data::Gauge(Gauge {
            data_points: points.clone(),
        }),
        metric::Data::Sum(Sum {
            data_points: points,
            aggregation_temporality: AggregationTemporality::Delta as i32,
            ..Default::default()
        }),
    ] {
        let metric = Metric {
            name: "requests".into(),
            data: Some(data),
            ..Default::default()
        };
        assert_omitted_and_stale_values(metric);
    }
}

fn assert_omitted_and_stale_values(metric: Metric) {
    let prepared =
        prepare_metrics(metrics_request(vec![metric]), &mut OtlpMetricCtx::default()).unwrap();
    assert_eq!(prepared.requests.len(), 2);
    for request in &prepared.requests {
        let rows = request.rows.as_ref().unwrap();
        let has_value = rows
            .schema
            .iter()
            .any(|c| c.column_name == greptime_value());
        assert_eq!(rows.rows.len(), if has_value { 2 } else { 3 });
        assert!(
            rows.rows
                .iter()
                .all(|row| row.values.len() == rows.schema.len())
        );
    }
    let conversion = prepared.finish(vec![None; 5], &Default::default()).unwrap();
    assert_eq!(conversion.outcome.accepted_data_points, 5);
    let rows = table_rows(&conversion.requests, "requests");
    let value = column_index(rows, greptime_value());
    for (index, row) in rows.rows.iter().enumerate() {
        if index % 2 == 0 {
            assert!(row.values[value].value_data.is_none());
        } else {
            let Some(ValueData::F64Value(value)) = row.values[value].value_data else {
                panic!("missing stale value")
            };
            assert_eq!(value.to_bits(), PROMETHEUS_STALE_NAN_BITS);
        }
    }
}

#[test]
fn test_summary_no_recorded_value_writes_stale_markers() {
    let metric = Metric {
        name: "latency".into(),
        data: Some(metric::Data::Summary(Summary {
            data_points: vec![SummaryDataPoint {
                time_unix_nano: 1_000_000,
                count: 3,
                sum: 1.5,
                quantile_values: vec![ValueAtQuantile {
                    quantile: 0.5,
                    value: 0.4,
                }],
                flags: DataPointFlags::NoRecordedValueMask as u32,
                ..Default::default()
            }],
        })),
        ..Default::default()
    };
    let conversion =
        to_grpc_insert_requests(metrics_request(vec![metric]), &mut OtlpMetricCtx::default())
            .unwrap();
    for table in ["latency", "latency_count", "latency_sum"] {
        let rows = table_rows(&conversion.requests, table);
        let value = column_index(rows, greptime_value());
        assert_eq!(rows.rows.len(), 1, "{table}");
        let Some(ValueData::F64Value(value)) = rows.rows[0].values[value].value_data else {
            panic!("missing value in {table}")
        };
        assert_eq!(value.to_bits(), PROMETHEUS_STALE_NAN_BITS, "{table}");
    }
}

#[test]
fn test_unmerged_batches_preserve_normalized_rows_and_metadata() {
    let mut first = gauge("same");
    first.unit = "seconds".into();
    let mut second = first.clone();
    if let Some(metric::Data::Gauge(data)) = second.data.as_mut() {
        data.data_points[0].value = Some(Value::AsDouble(8.0));
    }
    let mut prepared = prepare_metrics(
        metrics_request(vec![first, gauge("other"), second]),
        &mut OtlpMetricCtx::default(),
    )
    .unwrap();
    assert_eq!(prepared.requests.len(), 2);
    for request in &mut prepared.requests {
        let rows = request.rows.as_mut().unwrap();
        let timestamp = column_index(rows, greptime_timestamp());
        rows.schema[timestamp].datatype = ColumnDataType::TimestampMicrosecond as i32;
        for row in &mut rows.rows {
            row.values[timestamp].value_data = Some(ValueData::TimestampMicrosecondValue(123));
        }
    }
    let expected = prepared.requests.clone();
    let conversion = prepared.finish(vec![None; 3], &Default::default()).unwrap();
    assert_eq!(conversion.requests.inserts, expected);
    assert_eq!(conversion.rows, 3);
    assert_eq!(conversion.outcome.accepted_data_points, 3);
    let semantics = decode(&conversion.semantic_index);
    for request in &conversion.requests.inserts {
        assert_eq!(
            semantics[&request.table_name][SEMANTIC_METRIC_TYPE],
            METRIC_TYPE_GAUGE
        );
    }
}

#[test]
fn test_shared_batch_row_error_rejects_complete_histogram_point() {
    let mut metric = histogram_metric("latency");
    let Some(metric::Data::Histogram(data)) = &mut metric.data else {
        unreachable!()
    };
    data.data_points.push(data.data_points[0].clone());
    let prepared =
        prepare_metrics(metrics_request(vec![metric]), &mut OtlpMetricCtx::default()).unwrap();
    let mut errors: Vec<_> = prepared
        .requests
        .iter()
        .map(|request| vec![None; request.rows.as_ref().unwrap().rows.len()])
        .collect();
    let bucket = prepared
        .requests
        .iter()
        .position(|r| r.table_name == "latency_bucket")
        .unwrap();
    let second_point = errors[bucket].len() / 2;
    errors[bucket][second_point] = Some("invalid bucket".into());
    assert!(prepared.point_rejections(Vec::new()).is_err());
    let rejections = prepared.point_rejections(errors).unwrap();
    assert_eq!(rejections, vec![None, Some("invalid bucket".into())]);
    let conversion = prepared.finish(rejections, &Default::default()).unwrap();
    assert_eq!(conversion.outcome.accepted_data_points, 1);
    assert_eq!(conversion.outcome.rejected_data_points, 1);
    for table in ["latency_count", "latency_sum", "latency_bucket"] {
        assert_eq!(table_rows(&conversion.requests, table).rows.len(), 1);
    }
}

#[test]
fn test_gauge_ignores_start_time_but_validates_timestamp() {
    for with_metric_engine in [false, true] {
        let mut ctx = OtlpMetricCtx {
            with_metric_engine,
            ..Default::default()
        };
        let point = NumberDataPoint {
            time_unix_nano: 60_000_000_000,
            value: Some(Value::AsDouble(7.0)),
            ..Default::default()
        };
        let mut metric = gauge("gauge");
        let Some(metric::Data::Gauge(data)) = &mut metric.data else {
            unreachable!()
        };
        data.data_points = vec![point.clone()];
        let baseline =
            to_grpc_insert_requests(metrics_request(vec![metric.clone()]), &mut ctx).unwrap();
        assert_eq!(baseline.outcome.accepted_data_points, 1);

        for (start, timestamp, accepted) in [
            (120_000_000_000, point.time_unix_nano, 1),
            (u64::MAX, point.time_unix_nano, 1),
            (0, i64::MAX as u64 + 1, 0),
        ] {
            let Some(metric::Data::Gauge(data)) = &mut metric.data else {
                unreachable!()
            };
            data.data_points[0].start_time_unix_nano = start;
            data.data_points[0].time_unix_nano = timestamp;
            let conversion =
                to_grpc_insert_requests(metrics_request(vec![metric.clone()]), &mut ctx).unwrap();
            assert_eq!(conversion.outcome.accepted_data_points, accepted);
            assert_eq!(conversion.outcome.rejected_data_points, 1 - accepted);
            if accepted == 1 {
                assert_eq!(conversion.requests, baseline.requests);
            } else {
                assert!(conversion.requests.inserts.is_empty());
            }
        }

        let sum = Metric {
            name: "sum".into(),
            data: Some(metric::Data::Sum(Sum {
                data_points: vec![NumberDataPoint {
                    start_time_unix_nano: 120_000_000_000,
                    ..point
                }],
                aggregation_temporality: AggregationTemporality::Delta as i32,
                ..Default::default()
            })),
            ..Default::default()
        };
        let conversion = to_grpc_insert_requests(metrics_request(vec![sum]), &mut ctx).unwrap();
        assert_eq!(conversion.outcome.accepted_data_points, 0);
        assert_eq!(conversion.outcome.rejected_data_points, 1);
        assert!(conversion.requests.inserts.is_empty());
    }
}

#[test]
fn test_all_metric_families_isolate_invalid_attributes_and_fanout() {
    let families = [
        gauge("gauge"),
        Metric {
            name: "sum".into(),
            data: Some(metric::Data::Sum(Sum {
                data_points: vec![NumberDataPoint::default()],
                ..Default::default()
            })),
            ..Default::default()
        },
        histogram_metric("histogram"),
        Metric {
            name: "summary".into(),
            data: Some(metric::Data::Summary(Summary {
                data_points: vec![SummaryDataPoint {
                    count: 1,
                    sum: 1.0,
                    ..Default::default()
                }],
            })),
            ..Default::default()
        },
        exponential_metric(
            "native",
            vec![exponential_point()],
            AggregationTemporality::Delta,
        ),
    ];
    for family in families {
        for invalid_first in [false, true] {
            let mut metric = family.clone();
            macro_rules! add_invalid {
                ($data:ident) => {{
                    let mut invalid = $data.data_points[0].clone();
                    invalid.attributes = vec![
                        keyvalue("rejected_only", "bad"),
                        keyvalue(OTLP_AGGREGATION_TEMPORALITY_LABEL, "bad"),
                    ];
                    if invalid_first {
                        $data.data_points.insert(0, invalid);
                    } else {
                        $data.data_points.push(invalid);
                    }
                }};
            }
            match metric.data.as_mut().unwrap() {
                metric::Data::Gauge(data) => add_invalid!(data),
                metric::Data::Sum(data) => add_invalid!(data),
                metric::Data::Histogram(data) => add_invalid!(data),
                metric::Data::Summary(data) => add_invalid!(data),
                metric::Data::ExponentialHistogram(data) => add_invalid!(data),
            }
            let conversion = to_grpc_insert_requests(
                metrics_request(vec![metric, gauge("independent")]),
                &mut OtlpMetricCtx::default(),
            )
            .unwrap();
            assert_eq!(
                (
                    conversion.outcome.accepted_data_points,
                    conversion.outcome.rejected_data_points
                ),
                (2, 1),
                "{}",
                family.name
            );
            assert!(conversion.requests.inserts.iter().all(|r| {
                r.rows
                    .as_ref()
                    .unwrap()
                    .schema
                    .iter()
                    .all(|c| c.column_name != "rejected_only")
            }));
        }
    }
}

#[test]
fn test_fresh_conflicts_are_simultaneous_and_authoritative_rejection_wins() {
    let metrics = [
        histogram_metric("latency"),
        exponential_metric(
            "latency_bucket",
            vec![exponential_point()],
            AggregationTemporality::Delta,
        ),
        exponential_metric(
            "latency_count",
            vec![exponential_point()],
            AggregationTemporality::Delta,
        ),
    ];
    for order in [
        [0, 1, 2],
        [0, 2, 1],
        [1, 0, 2],
        [1, 2, 0],
        [2, 0, 1],
        [2, 1, 0],
    ] {
        let mut input = order
            .iter()
            .map(|&i| metrics[i].clone())
            .collect::<Vec<_>>();
        input.push(gauge("independent"));
        let conversion = to_grpc_insert_requests(
            metrics_request(input.clone()),
            &mut OtlpMetricCtx::default(),
        )
        .unwrap();
        assert_eq!(
            (
                conversion.outcome.accepted_data_points,
                conversion.outcome.rejected_data_points
            ),
            (1, 3)
        );
        assert_eq!(conversion.requests.inserts.len(), 1);
        assert_eq!(conversion.requests.inserts[0].table_name, "independent");

        let prepared =
            prepare_metrics(metrics_request(input), &mut OtlpMetricCtx::default()).unwrap();
        let mut rejections = vec![None; 4];
        rejections[order.iter().position(|i| *i == 0).unwrap()] =
            Some("incompatible existing latency_sum".into());
        let conversion = prepared
            .finish(rejections, &std::collections::HashMap::new())
            .unwrap();
        assert_eq!(
            (
                conversion.outcome.accepted_data_points,
                conversion.outcome.rejected_data_points
            ),
            (3, 1)
        );
        assert!(!decode(&conversion.semantic_index).contains_key("latency_sum"));
    }
}

#[test]
fn test_semantics_only_describe_actual_outputs() {
    let mut histogram = histogram_metric("latency");
    if let Some(metric::Data::Histogram(data)) = histogram.data.as_mut() {
        data.data_points[0].sum = None;
    }
    let summary = Metric {
        name: "summary".into(),
        data: Some(metric::Data::Summary(Summary {
            data_points: vec![SummaryDataPoint::default()],
        })),
        ..Default::default()
    };
    for reverse in [false, true] {
        let mut input = vec![
            histogram.clone(),
            gauge("latency_sum"),
            summary.clone(),
            gauge("summary"),
        ];
        if reverse {
            input.reverse();
        }
        let conversion =
            to_grpc_insert_requests(metrics_request(input), &mut OtlpMetricCtx::default()).unwrap();
        for name in ["latency_sum", "summary"] {
            let semantics = decode(&conversion.semantic_index);
            assert_eq!(semantics[name][SEMANTIC_METRIC_TYPE], METRIC_TYPE_GAUGE);
            assert!(!semantics[name].contains_key(SEMANTIC_METRIC_TEMPORALITY));
        }
    }
}

#[test]
fn test_invalid_emitted_names_and_valid_empty_base_fanout() {
    for reverse in [false, true] {
        let mut metrics = vec![gauge("!!!"), histogram_metric("!!!"), gauge("valid")];
        if reverse {
            metrics.reverse();
        }
        let conversion =
            to_grpc_insert_requests(metrics_request(metrics), &mut OtlpMetricCtx::default())
                .unwrap();
        assert_eq!(
            (
                conversion.outcome.accepted_data_points,
                conversion.outcome.rejected_data_points
            ),
            (2, 1)
        );
        assert!(
            conversion
                .requests
                .inserts
                .iter()
                .all(|r| !r.table_name.is_empty())
        );
        assert!(
            conversion
                .requests
                .inserts
                .iter()
                .any(|r| r.table_name == "_bucket")
        );
    }
}

#[test]
fn test_shared_physical_conflicts_and_independent_backings() {
    use common_query::prelude::greptime_native_histogram;
    for reverse in [false, true] {
        let mut scalar = gauge("scalar");
        if let Some(metric::Data::Gauge(data)) = scalar.data.as_mut() {
            data.data_points[0]
                .attributes
                .push(keyvalue(greptime_native_histogram(), "tag"));
        }
        let mut metrics = vec![
            scalar,
            exponential_metric(
                "native",
                vec![exponential_point()],
                AggregationTemporality::Delta,
            ),
            gauge("independent"),
        ];
        if reverse {
            metrics.reverse();
        }
        for shared in [false, true] {
            let prepared = prepare_metrics(
                metrics_request(metrics.clone()),
                &mut OtlpMetricCtx::default(),
            )
            .unwrap();
            let backing = std::collections::HashMap::from([
                ("scalar".into(), "physical".into()),
                (
                    "native".into(),
                    if shared { "physical" } else { "other" }.into(),
                ),
                ("independent".into(), "physical".into()),
            ]);
            let conversion = prepared.finish(vec![None; 3], &backing).unwrap();
            assert_eq!(
                (
                    conversion.outcome.accepted_data_points,
                    conversion.outcome.rejected_data_points
                ),
                if shared { (1, 2) } else { (3, 0) }
            );
        }
    }
}

#[test]
fn test_cumulative_and_unspecified_histogram_validation() {
    for temporality in [
        AggregationTemporality::Cumulative,
        AggregationTemporality::Unspecified,
    ] {
        let convert = |data_points| {
            let metric = Metric {
                name: "latency".to_string(),
                data: Some(metric::Data::Histogram(Histogram {
                    data_points,
                    aggregation_temporality: temporality as i32,
                })),
                ..Default::default()
            };
            to_grpc_insert_requests(metrics_request(vec![metric]), &mut OtlpMetricCtx::default())
                .unwrap()
        };

        // 1. Reported layout mismatch (missing +Inf bucket).
        // 2. Extra buckets beyond explicit_bounds.len() + 1.
        // 3. Isolated bucket count total mismatch with valid layout length.
        for (point, expected_err) in [
            (
                HistogramDataPoint {
                    explicit_bounds: vec![0.0, 1.0],
                    bucket_counts: vec![1, 2],
                    count: 8,
                    sum: Some(10.0),
                    ..Default::default()
                },
                "bucket_counts length",
            ),
            (
                HistogramDataPoint {
                    explicit_bounds: vec![0.0],
                    bucket_counts: vec![1, 2, 3],
                    count: 6,
                    ..Default::default()
                },
                "bucket_counts length",
            ),
            (
                HistogramDataPoint {
                    explicit_bounds: vec![0.0, 1.0],
                    bucket_counts: vec![1, 2, 4],
                    count: 8,
                    sum: Some(10.0),
                    ..Default::default()
                },
                "buckets contain 7 observations, declared count is 8",
            ),
        ] {
            let conversion = convert(vec![point]);
            assert_eq!(
                0, conversion.outcome.accepted_data_points,
                "{temporality:?}"
            );
            assert_eq!(
                1, conversion.outcome.rejected_data_points,
                "{temporality:?}"
            );
            assert!(
                conversion
                    .outcome
                    .error_message
                    .as_deref()
                    .unwrap()
                    .contains(expected_err),
                "{temporality:?}: {:?}",
                conversion.outcome.error_message
            );
            assert!(conversion.requests.inserts.is_empty());
        }

        // 4. Bounds checks: non-finite or non-strictly-increasing explicit_bounds.
        for bounds in [
            vec![0.0, f64::INFINITY],
            vec![f64::NEG_INFINITY, 1.0],
            vec![f64::NAN],
            vec![1.0, 1.0],
            vec![2.0, 1.0],
        ] {
            let bucket_len = bounds.len() + 1;
            let point = HistogramDataPoint {
                explicit_bounds: bounds,
                bucket_counts: vec![1; bucket_len],
                count: bucket_len as u64,
                ..Default::default()
            };
            let conversion = convert(vec![point]);
            assert_eq!(
                0, conversion.outcome.accepted_data_points,
                "{temporality:?}"
            );
            assert_eq!(
                1, conversion.outcome.rejected_data_points,
                "{temporality:?}"
            );
            assert!(
                conversion
                    .outcome
                    .error_message
                    .as_deref()
                    .unwrap()
                    .contains("explicit_bounds must be finite and strictly increasing"),
                "{temporality:?}: {:?}",
                conversion.outcome.error_message
            );
        }

        // 5. Zero-count sum check.
        for bad_sum in [Some(1.0), Some(f64::NAN)] {
            let conversion = convert(vec![HistogramDataPoint {
                count: 0,
                sum: bad_sum,
                ..Default::default()
            }]);
            assert_eq!(
                0, conversion.outcome.accepted_data_points,
                "{temporality:?}"
            );
            assert_eq!(
                1, conversion.outcome.rejected_data_points,
                "{temporality:?}"
            );
            assert!(
                conversion
                    .outcome
                    .error_message
                    .as_deref()
                    .unwrap()
                    .contains("sum must be absent or zero when count is zero"),
                "{temporality:?}: {:?}",
                conversion.outcome.error_message
            );
        }
        for ok_sum in [Some(0.0), None] {
            let conversion = convert(vec![HistogramDataPoint {
                count: 0,
                sum: ok_sum,
                ..Default::default()
            }]);
            assert_eq!(
                1, conversion.outcome.accepted_data_points,
                "{temporality:?}"
            );
            assert_eq!(
                0, conversion.outcome.rejected_data_points,
                "{temporality:?}"
            );
        }

        // 6. Valid edge shapes preserved: count-only, single +Inf bucket, and NoRecordedValueMask tombstone.
        let valid_edges = vec![
            HistogramDataPoint {
                count: 8,
                sum: Some(4.0),
                ..Default::default()
            },
            HistogramDataPoint {
                count: 8,
                sum: Some(4.0),
                bucket_counts: vec![8],
                ..Default::default()
            },
            HistogramDataPoint {
                count: u64::MAX,
                sum: Some(99.0),
                bucket_counts: vec![u64::MAX, 1],
                explicit_bounds: vec![3.0, 2.0],
                flags: DataPointFlags::NoRecordedValueMask as u32,
                ..Default::default()
            },
        ];
        let conversion = convert(valid_edges);
        assert_eq!(
            3, conversion.outcome.accepted_data_points,
            "{temporality:?}"
        );
        assert_eq!(
            0, conversion.outcome.rejected_data_points,
            "{temporality:?}"
        );
    }
}
