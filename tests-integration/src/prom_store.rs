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

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use api::prom_store::remote::label_matcher::Type as MatcherType;
    use api::prom_store::remote::{
        Label, LabelMatcher, Query, ReadRequest, ReadResponse, Sample, TimeSeries, WriteRequest,
    };
    use api::v1::value::ValueData;
    use api::v1::{
        ColumnDataType, Row, RowInsertRequest, RowInsertRequests, Rows, SemanticType, Value,
    };
    use client::OutputData;
    use common_catalog::consts::DEFAULT_CATALOG_NAME;
    use datatypes::arrow::array::AsArray;
    use datatypes::arrow::datatypes::{
        DataType, TimeUnit, TimestampMicrosecondType, TimestampMillisecondType,
        TimestampNanosecondType, TimestampSecondType,
    };
    use frontend::instance::Instance;
    use prost::Message;
    use servers::http::prom_store::PHYSICAL_TABLE_PARAM;
    use servers::http::test_helpers::{TestClient, TestResponse};
    use servers::http::{HttpOptions, HttpServerBuilder};
    use servers::prom_store;
    use servers::prom_store::to_grpc_row_insert_requests;
    use servers::query_handler::PromStoreProtocolHandler;
    use servers::query_handler::sql::SqlQueryHandler;
    use session::context::QueryContext;

    use crate::standalone::GreptimeDbStandaloneBuilder;
    use crate::tests;

    #[tokio::test(flavor = "multi_thread")]
    async fn test_table_batch_combined_memory_limit() {
        use std::time::Duration;

        use api::greptime_proto::io::prometheus::write::v2;
        use frontend::service_config::BatcherOptions;
        use servers::batcher::BatchingProtocol;
        use servers::prom_remote_write::validation::PromValidationMode;

        let label = "x".repeat(64 * 1024);
        let v1 = WriteRequest {
            timeseries: vec![TimeSeries {
                labels: vec![
                    Label {
                        name: "__name__".into(),
                        value: "quota_probe".into(),
                    },
                    Label {
                        name: "job".into(),
                        value: label.clone(),
                    },
                ],
                samples: vec![Sample {
                    value: 1.0,
                    timestamp: 1,
                }],
                ..Default::default()
            }],
            ..Default::default()
        };
        let v2 = v2::Request {
            symbols: vec![
                "".into(),
                "__name__".into(),
                "quota_probe".into(),
                "job".into(),
                "x".repeat(32 * 1024),
            ],
            timeseries: vec![v2::TimeSeries {
                labels_refs: vec![1, 2, 3, 4],
                samples: vec![v2::Sample {
                    value: 1.0,
                    timestamp: 1,
                    ..Default::default()
                }],
                ..Default::default()
            }],
        };
        for limit in [320 * 1024, 768 * 1024, 0] {
            let standalone = GreptimeDbStandaloneBuilder::new(&format!("combined_memory_{limit}"))
                .with_write_memory_limit(limit)
                .with_table_batcher(BatcherOptions {
                    protocols: vec![BatchingProtocol::Prom, BatchingProtocol::Influxdb],
                    pending_rows_flush_interval: Duration::from_millis(10),
                    ..Default::default()
                })
                .build()
                .await;
            let instance = standalone.fe_instance();
            let memory = instance.server_memory_limiter();
            let build_server = |protocols| {
                HttpServerBuilder::new(HttpOptions::default())
                    .with_memory_limiter(memory.clone())
                    .with_batching_protocols(protocols)
                    .with_influxdb_handler(instance.clone())
                    .with_prom_handler(
                        instance.clone(),
                        None,
                        false,
                        false,
                        PromValidationMode::Strict,
                        None,
                    )
                    .build()
            };
            let server = build_server(vec![BatchingProtocol::Prom, BatchingProtocol::Influxdb]);
            let client = TestClient::new(server.build(server.make_app()).unwrap()).await;
            let v2_body = prom_store::snappy_compress(&v2.encode_to_vec()).unwrap();
            // The v2 decoder itself fits; the rejection below must happen during Arrow admission.
            let unbatched = build_server(vec![]);
            let unbatched = TestClient::new(unbatched.build(unbatched.make_app()).unwrap()).await;
            let response = unbatched
                .post("/v1/prometheus/write")
                .header(
                    "content-type",
                    "application/x-protobuf;proto=io.prometheus.write.v2.Request",
                )
                .header("content-encoding", "snappy")
                .body(v2_body.clone())
                .send()
                .await;
            assert!(response.status().is_success(), "{}", response.text().await);
            assert_eq!(memory.used_bytes(), 0);

            for (path, content_type, encoding, body, fits_alone) in [
                // The longer label still fits in Arrow when only the compressed body is retained.
                (
                    "/v1/prometheus/write",
                    "application/x-protobuf",
                    "snappy",
                    prom_store::snappy_compress(&v1.encode_to_vec()).unwrap(),
                    true,
                ),
                (
                    "/v1/influxdb/write",
                    "text/plain",
                    "identity",
                    format!("quota_probe,job={label} greptime_value=1 1000000").into_bytes(),
                    false,
                ),
                (
                    "/v1/prometheus/write",
                    "application/x-protobuf;proto=io.prometheus.write.v2.Request",
                    "snappy",
                    v2_body,
                    false,
                ),
            ] {
                let response = client
                    .post(path)
                    .header("content-type", content_type)
                    .header("content-encoding", encoding)
                    .body(body)
                    .send()
                    .await;
                if limit == 320 * 1024 && !fits_alone {
                    assert_eq!(response.status(), 429, "{}", response.text().await);
                } else {
                    assert!(response.status().is_success(), "{}", response.text().await);
                }
                tokio::time::timeout(Duration::from_secs(5), async {
                    while memory.used_bytes() != 0 {
                        tokio::task::yield_now().await;
                    }
                })
                .await
                .unwrap();
            }
        }
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn test_exemplar_v1_wide_label_quota_with_storage_toggle() {
        use std::time::Duration;

        use api::prom_store::remote::Exemplar;
        use servers::prom_remote_write::REMOTE_WRITE_V1_VERSION;
        use servers::prom_remote_write::validation::PromValidationMode;

        if crate::test_util::isolate_process_global_counter_test(
            module_path!(),
            "test_exemplar_v1_wide_label_quota_with_storage_toggle",
        ) {
            return;
        }

        let exemplar_count = 128usize;
        let label = "x".repeat(64 * 1024);
        let v1 = WriteRequest {
            timeseries: vec![TimeSeries {
                labels: vec![
                    Label {
                        name: "__name__".into(),
                        value: "quota_v1_exemplar_probe".into(),
                    },
                    Label {
                        name: "job".into(),
                        value: label,
                    },
                ],
                samples: vec![Sample {
                    value: 1.0,
                    timestamp: 1000,
                }],
                exemplars: vec![
                    Exemplar {
                        labels: vec![Label {
                            name: "trace_id".into(),
                            value: "abc".into(),
                        }],
                        value: 0.5,
                        timestamp: 1000,
                    };
                    exemplar_count
                ],
                ..Default::default()
            }],
            ..Default::default()
        };
        let body = prom_store::snappy_compress(&v1.encode_to_vec()).unwrap();
        let limit = 1024 * 1024;
        let dropped =
            servers::metrics::EXEMPLARS_DROPPED_TOTAL.with_label_values(&["prometheus_v1"]);
        let written_exemplars = servers::metrics::PROM_STORE_REMOTE_WRITE_EXEMPLARS
            .with_label_values(&["public", REMOTE_WRITE_V1_VERSION]);

        for store_exemplars in [true, false] {
            let standalone =
                GreptimeDbStandaloneBuilder::new(&format!("v1_wide_label_quota_{store_exemplars}"))
                    .with_write_memory_limit(limit)
                    .build()
                    .await;
            let instance = standalone.fe_instance();
            let memory = instance.server_memory_limiter();
            let server = HttpServerBuilder::new(HttpOptions::default())
                .with_memory_limiter(memory.clone())
                .with_prom_handler(
                    instance.clone(),
                    None,
                    true,
                    store_exemplars,
                    PromValidationMode::Strict,
                    None,
                )
                .build();
            let client = TestClient::new(server.build(server.make_app()).unwrap()).await;

            let before_dropped = dropped.get();
            let before_written = written_exemplars.get();
            let response = client
                .post("/v1/prometheus/write?db=public")
                .header("content-type", "application/x-protobuf")
                .header("content-encoding", "snappy")
                .body(body.clone())
                .send()
                .await;

            if store_exemplars {
                assert_eq!(
                    response.status(),
                    429,
                    "enabled storage must reject exemplar expansion over quota: {}",
                    response.text().await
                );
            } else {
                assert_eq!(response.status(), 204, "{}", response.text().await);
                assert_eq!(dropped.get() - before_dropped, exemplar_count as u64);
                assert_eq!(written_exemplars.get() - before_written, 0);

                let output = instance
                    .do_query(
                        "SELECT COUNT(*) FROM quota_v1_exemplar_probe",
                        QueryContext::arc(),
                    )
                    .await
                    .remove(0)
                    .unwrap();
                let OutputData::Stream(stream) = output.data else {
                    unreachable!()
                };
                let batches = common_recordbatch::RecordBatches::try_collect(stream)
                    .await
                    .unwrap()
                    .take();
                assert_eq!(
                    batches[0]
                        .column(0)
                        .as_primitive::<datatypes::arrow::datatypes::Int64Type>()
                        .value(0),
                    1
                );
                assert!(
                    instance
                        .do_query(
                            "SELECT COUNT(*) FROM greptime_metrics_exemplars",
                            QueryContext::arc(),
                        )
                        .await
                        .remove(0)
                        .is_err(),
                    "exemplar table must not be created when store_exemplars is false"
                );
            }
            tokio::time::timeout(Duration::from_secs(5), async {
                while memory.used_bytes() != 0 {
                    tokio::task::yield_now().await;
                }
            })
            .await
            .unwrap();
        }
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn test_exemplar_wide_schema_conversion_memory_limit() {
        use std::time::Duration;

        use api::prom_store::remote::Exemplar;
        use frontend::service_config::BatcherOptions;
        use otel_arrow_rust::proto::opentelemetry::collector::metrics::v1::ExportMetricsServiceRequest;
        use otel_arrow_rust::proto::opentelemetry::metrics::v1 as otlp;
        use servers::batcher::BatchingProtocol;
        use servers::prom_remote_write::validation::PromValidationMode;

        let v1 = WriteRequest {
            timeseries: vec![TimeSeries {
                labels: vec![
                    Label {
                        name: "__name__".into(),
                        value: "probe_metric".into(),
                    },
                    Label {
                        name: "job".into(),
                        value: "api".into(),
                    },
                ],
                samples: vec![Sample {
                    value: 1.0,
                    timestamp: 60_000,
                }],
                exemplars: vec![
                    Exemplar {
                        labels: vec![Label {
                            name: "trace_id".into(),
                            value: "abc".into()
                        }],
                        value: 0.5,
                        timestamp: 60_000,
                    };
                    1000
                ],
                ..Default::default()
            }],
            ..Default::default()
        };
        let otlp = ExportMetricsServiceRequest {
            resource_metrics: vec![otlp::ResourceMetrics {
                scope_metrics: vec![otlp::ScopeMetrics {
                    metrics: vec![otlp::Metric {
                        name: "probe_metric".into(),
                        data: Some(otlp::metric::Data::Gauge(otlp::Gauge {
                            data_points: vec![otlp::NumberDataPoint {
                                time_unix_nano: 62_000_000_000,
                                value: Some(otlp::number_data_point::Value::AsDouble(1.0)),
                                exemplars: vec![
                                    otlp::Exemplar {
                                        time_unix_nano: 62_000_000_000,
                                        value: Some(otlp::exemplar::Value::AsDouble(0.5)),
                                        trace_id: vec![0xab; 16],
                                        ..Default::default()
                                    };
                                    1000
                                ],
                                ..Default::default()
                            }],
                        })),
                        ..Default::default()
                    }],
                    ..Default::default()
                }],
                ..Default::default()
            }],
        };
        let limit = 4 * 1024 * 1024;
        let standalone = GreptimeDbStandaloneBuilder::new("exemplar_wide_memory_limit")
            .with_otlp_store_exemplars(true)
            .with_write_memory_limit(limit)
            .with_table_batcher(BatcherOptions {
                protocols: vec![BatchingProtocol::Prom, BatchingProtocol::Otlp],
                pending_rows_flush_interval: Duration::from_millis(10),
                ..Default::default()
            })
            .build()
            .await;
        let instance = standalone.fe_instance();
        let memory = instance.server_memory_limiter();
        assert_eq!(memory.limit_bytes(), limit);
        let server = HttpServerBuilder::new(HttpOptions::default())
            .with_memory_limiter(memory.clone())
            .with_batching_protocols(vec![BatchingProtocol::Prom, BatchingProtocol::Otlp])
            .with_otlp_handler(instance.clone(), true)
            .with_prom_handler(
                instance.clone(),
                None,
                true,
                true,
                PromValidationMode::Strict,
                None,
            )
            .build();
        let client = TestClient::new(server.build(server.make_app()).unwrap()).await;

        let names = (0..2048).map(|i| format!("tag_{i}")).collect::<Vec<_>>();
        let hints = (0..512)
            .map(|i| format!("h_{i} STRING"))
            .collect::<Vec<_>>()
            .join(", ");
        for sql in [
            "CREATE TABLE probe_physical (greptime_timestamp TIMESTAMP(3) TIME INDEX, greptime_value DOUBLE) ENGINE=metric WITH ('physical_metric_table'='')",
            "CREATE TABLE probe_metric (greptime_timestamp TIMESTAMP(3) TIME INDEX, greptime_value DOUBLE, job STRING, PRIMARY KEY(job)) ENGINE=metric WITH ('on_physical_table'='probe_physical')",
        ] {
            instance
                .do_query(sql, QueryContext::arc())
                .await
                .remove(0)
                .unwrap();
        }

        let wide_tags_ddl = format!(
            "CREATE TABLE greptime_metrics_exemplars (__table_id INT UNSIGNED NOT NULL, __tsid BIGINT UNSIGNED NOT NULL, greptime_metric STRING, greptime_timestamp TIMESTAMP(9) TIME INDEX, greptime_value DOUBLE, greptime_exemplar_labels JSON2, job STRING, {}, PRIMARY KEY (__table_id, __tsid, greptime_metric, job, {})) ENGINE=mito WITH ('append_mode'='true', 'primary_key_encoding'='sparse')",
            names
                .iter()
                .map(|n| format!("{n} STRING"))
                .collect::<Vec<_>>()
                .join(","),
            names.join(",")
        );
        // Wide destination JSON2 type hints still expand per hinted field at conversion time
        // and must be rejected non-blockingly under the 4 MiB quota.
        let wide_hints_ddl = format!(
            "CREATE TABLE greptime_metrics_exemplars (__table_id INT UNSIGNED NOT NULL, __tsid BIGINT UNSIGNED NOT NULL, greptime_metric STRING, greptime_timestamp TIMESTAMP(9) TIME INDEX, greptime_value DOUBLE, greptime_exemplar_labels JSON2(max_auto_expanded_paths=0, trace_id STRING, {hints}), job STRING, PRIMARY KEY (__table_id, __tsid, greptime_metric, job)) ENGINE=mito WITH ('append_mode'='true', 'primary_key_encoding'='sparse')"
        );

        let requests = [
            ("/v1/otlp/v1/metrics", "identity", otlp.encode_to_vec()),
            // Metric-engine Remote Write bypasses ordinary-table Arrow batching.
            (
                "/v1/prometheus/write",
                "snappy",
                prom_store::snappy_compress(&v1.encode_to_vec()).unwrap(),
            ),
        ];

        for (ddl, reject) in [(&wide_tags_ddl, false), (&wide_hints_ddl, true)] {
            instance
                .do_query(
                    "DROP TABLE IF EXISTS greptime_metrics_exemplars",
                    QueryContext::arc(),
                )
                .await
                .remove(0)
                .unwrap();
            instance
                .do_query(ddl, QueryContext::arc())
                .await
                .remove(0)
                .unwrap();

            let mut expected_rows = 0;
            for (path, encoding, body) in &requests {
                let response = client
                    .post(path)
                    .header("content-type", "application/x-protobuf")
                    .header("content-encoding", *encoding)
                    .body(body.clone())
                    .send()
                    .await;
                if reject {
                    assert_eq!(response.status(), 429, "{path}: {}", response.text().await);
                } else {
                    assert!(
                        response.status().is_success(),
                        "{path}, quota={limit}: {}",
                        response.text().await
                    );
                    expected_rows += 1000;
                }
                tokio::time::timeout(Duration::from_secs(5), async {
                    while memory.used_bytes() != 0 {
                        tokio::task::yield_now().await;
                    }
                })
                .await
                .unwrap();
                let output = instance
                    .do_query(
                        "SELECT COUNT(*) FROM greptime_metrics_exemplars",
                        QueryContext::arc(),
                    )
                    .await
                    .remove(0)
                    .unwrap();
                let OutputData::Stream(stream) = output.data else {
                    unreachable!()
                };
                let batches = common_recordbatch::RecordBatches::try_collect(stream)
                    .await
                    .unwrap()
                    .take();
                assert_eq!(
                    batches[0]
                        .column(0)
                        .as_primitive::<datatypes::arrow::datatypes::Int64Type>()
                        .value(0),
                    expected_rows
                );
            }
        }
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn test_standalone_prom_store_remote_rw_default_physical_table() {
        common_telemetry::init_default_ut_logging();
        let standalone = GreptimeDbStandaloneBuilder::new(
            "test_standalone_prom_store_remote_rw_default_physical_table",
        )
        .build()
        .await;
        let instance = standalone.fe_instance();

        test_prom_store_remote_rw(instance, None).await;
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn test_distributed_prom_store_remote_rw_default_physical_table() {
        common_telemetry::init_default_ut_logging();
        let distributed = tests::create_distributed_instance(
            "test_distributed_prom_store_remote_rw_default_physical_table",
        )
        .await;
        test_prom_store_remote_rw(&distributed.frontend(), None).await;
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn test_standalone_prom_store_remote_rw_custom_physical_table() {
        common_telemetry::init_default_ut_logging();
        let standalone = GreptimeDbStandaloneBuilder::new(
            "test_standalone_prom_store_remote_rw_custom_physical_table",
        )
        .build()
        .await;
        let instance = standalone.fe_instance();

        test_prom_store_remote_rw(instance, Some("my_custom_physical_table".to_string())).await;
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn test_distributed_prom_store_remote_rw_custom_physical_table() {
        common_telemetry::init_default_ut_logging();
        let distributed = tests::create_distributed_instance(
            "test_distributed_prom_store_remote_rw_custom_physical_table",
        )
        .await;
        test_prom_store_remote_rw(
            &distributed.frontend(),
            Some("my_custom_physical_table".to_string()),
        )
        .await;
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn test_standalone_prom_store_remote_rw_microsecond_physical_table() {
        common_telemetry::init_default_ut_logging();
        let standalone =
            GreptimeDbStandaloneBuilder::new("test_prom_store_remote_rw_us_physical_table")
                .build()
                .await;
        let instance = standalone.fe_instance();

        test_prom_store_remote_rw_non_millisecond_physical_table(
            instance,
            "TIMESTAMP(6)",
            TimeUnit::Microsecond,
            1_000_000,
            2_000_000,
        )
        .await;
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn test_distributed_prom_store_remote_rw_microsecond_physical_table() {
        common_telemetry::init_default_ut_logging();
        let distributed =
            tests::create_distributed_instance("test_prom_store_remote_rw_us_physical_table").await;
        test_prom_store_remote_rw_non_millisecond_physical_table(
            &distributed.frontend(),
            "TIMESTAMP(6)",
            TimeUnit::Microsecond,
            1_000_000,
            2_000_000,
        )
        .await;
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn test_standalone_prom_store_remote_rw_seconds_physical_table() {
        common_telemetry::init_default_ut_logging();
        let standalone =
            GreptimeDbStandaloneBuilder::new("test_prom_store_remote_rw_s_physical_table")
                .build()
                .await;
        let instance = standalone.fe_instance();

        // Narrowing truncates: 1000ms/2000ms -> 1s/2s.
        test_prom_store_remote_rw_non_millisecond_physical_table(
            instance,
            "TIMESTAMP(0)",
            TimeUnit::Second,
            1,
            2,
        )
        .await;
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn test_standalone_prom_store_remote_rw_nanoseconds_physical_table() {
        common_telemetry::init_default_ut_logging();
        let standalone =
            GreptimeDbStandaloneBuilder::new("test_prom_store_remote_rw_ns_physical_table")
                .build()
                .await;
        let instance = standalone.fe_instance();

        // Lossless widening: 1000ms/2000ms -> 1e9ns/2e9ns.
        test_prom_store_remote_rw_non_millisecond_physical_table(
            instance,
            "TIMESTAMP(9)",
            TimeUnit::Nanosecond,
            1_000_000_000,
            2_000_000_000,
        )
        .await;
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn test_standalone_prom_remote_write_auto_create_microsecond_physical_table() {
        common_telemetry::init_default_ut_logging();
        let standalone = GreptimeDbStandaloneBuilder::new("test_prom_rw_auto_create_us_physical")
            .with_auto_create_physical_table_timestamp_unit(
                common_time::timestamp::TimeUnit::Microsecond,
            )
            .build()
            .await;
        let instance = standalone.fe_instance();

        let db = "prometheus_auto_create_us";
        let ctx = Arc::new(QueryContext::with(DEFAULT_CATALOG_NAME, db));
        assert!(
            SqlQueryHandler::do_query(
                instance.as_ref(),
                &format!("CREATE DATABASE IF NOT EXISTS {db}"),
                ctx.clone(),
            )
            .await
            .first()
            .unwrap()
            .is_ok()
        );

        // No manual table creation: both the physical table and the logical
        // table `metric1` must be auto-created by the write, with a
        // microsecond time index inherited from the physical table.
        let write_request = WriteRequest {
            timeseries: vec![prom_store::mock_timeseries()[0].clone()],
            ..Default::default()
        };
        let (row_inserts, _) = to_grpc_row_insert_requests(&write_request).unwrap();
        instance
            .write(row_inserts, ctx.clone(), true)
            .await
            .unwrap();

        for table in ["greptime_physical_table", "metric1"] {
            let mut output = instance
                .do_query(
                    &format!("SELECT greptime_timestamp FROM {table}"),
                    ctx.clone(),
                )
                .await;
            let OutputData::Stream(stream) = output.remove(0).unwrap().data else {
                unreachable!()
            };
            let batches = common_recordbatch::RecordBatches::try_collect(stream)
                .await
                .unwrap()
                .take();
            assert_eq!(batches[0].num_rows(), 2, "unexpected rows in {table}");
            let ts_column = batches[0].column(0);
            assert_eq!(
                ts_column.data_type(),
                &DataType::Timestamp(TimeUnit::Microsecond, None),
                "unexpected time index type in {table}"
            );
            let timestamps = ts_column
                .as_primitive::<TimestampMicrosecondType>()
                .values();
            assert_eq!(timestamps.to_vec(), vec![1_000_000, 2_000_000]);
        }

        // Remote read narrows microsecond timestamps back to milliseconds.
        let read_request = ReadRequest {
            queries: vec![Query {
                start_timestamp_ms: 1000,
                end_timestamp_ms: 2000,
                matchers: vec![LabelMatcher {
                    name: prom_store::METRIC_NAME_LABEL.to_string(),
                    value: "metric1".to_string(),
                    r#type: 0,
                }],
                ..Default::default()
            }],
            ..Default::default()
        };
        let resp = instance.read(read_request, ctx.clone()).await.unwrap();
        let body = prom_store::snappy_decompress(&resp.body).unwrap();
        let read_response = ReadResponse::decode(&body[..]).unwrap();
        let samples = &read_response.results[0].timeseries[0].samples;
        assert_eq!(
            samples.clone(),
            vec![
                Sample {
                    value: 1.0,
                    timestamp: 1000
                },
                Sample {
                    value: 2.0,
                    timestamp: 2000
                }
            ]
        );
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn test_standalone_prom_batcher_auto_create_microsecond_physical_table() {
        use servers::batcher::logical_table::PendingRowsSchemaAlterer;

        common_telemetry::init_default_ut_logging();
        let standalone = GreptimeDbStandaloneBuilder::new("test_prom_batcher_auto_create_us")
            .with_auto_create_physical_table_timestamp_unit(
                common_time::timestamp::TimeUnit::Microsecond,
            )
            .build()
            .await;
        let instance = standalone.fe_instance();

        // Drives the batcher's schema-alterer path: a missing physical table is
        // auto-created with the configured microsecond unit, and new logical
        // tables aligned to it.
        let db = "prometheus_batcher_auto_create_us";
        let ctx = Arc::new(QueryContext::with(DEFAULT_CATALOG_NAME, db));
        assert!(
            SqlQueryHandler::do_query(
                instance.as_ref(),
                &format!("CREATE DATABASE IF NOT EXISTS {db}"),
                ctx.clone(),
            )
            .await
            .first()
            .unwrap()
            .is_ok()
        );
        // The batcher aligns request schemas to the physical table's unit
        // before invoking the schema alterer, so the schema below arrives in
        // the configured microsecond unit. A missing physical table must be
        // auto-created with the same unit.
        let request_schema = vec![
            api::v1::ColumnSchema {
                column_name: "greptime_timestamp".to_string(),
                datatype: ColumnDataType::TimestampMicrosecond as i32,
                semantic_type: SemanticType::Timestamp as i32,
                datatype_extension: None,
                options: None,
            },
            api::v1::ColumnSchema {
                column_name: "greptime_value".to_string(),
                datatype: ColumnDataType::Float64 as i32,
                semantic_type: SemanticType::Field as i32,
                datatype_extension: None,
                options: None,
            },
            api::v1::ColumnSchema {
                column_name: "job".to_string(),
                datatype: ColumnDataType::String as i32,
                semantic_type: SemanticType::Tag as i32,
                datatype_extension: None,
                options: None,
            },
        ];
        instance
            .create_tables_if_missing_batch(
                DEFAULT_CATALOG_NAME,
                db,
                &[("metric1", request_schema.as_slice())],
                ctx.clone(),
            )
            .await
            .unwrap();

        for table in ["greptime_physical_table", "metric1"] {
            let mut output = instance
                .do_query(
                    &format!(
                        "SELECT greptime_data_type FROM information_schema.columns \
                         WHERE table_schema='{db}' AND table_name='{table}' \
                         AND column_name='greptime_timestamp'"
                    ),
                    ctx.clone(),
                )
                .await;
            let OutputData::Stream(stream) = output.remove(0).unwrap().data else {
                unreachable!()
            };
            let batches = common_recordbatch::RecordBatches::try_collect(stream)
                .await
                .unwrap()
                .take();
            assert_eq!(
                batches[0].num_rows(),
                1,
                "missing time index column in {table}"
            );
            let data_type = batches[0].column(0).as_string::<i32>().value(0);
            assert_eq!(
                data_type, "TimestampMicrosecond",
                "unexpected time index type in {table}"
            );
        }
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn test_prom_batcher_respects_disabled_auto_create() {
        use std::time::Duration;

        use common_base::Plugins;
        use frontend::server::Services;
        use frontend::service_config::BatcherOptions;
        use servers::batcher::BatchingProtocol;

        let standalone = GreptimeDbStandaloneBuilder::new("prom_batcher_no_auto_create")
            .with_auto_create_table(false)
            .with_logical_batcher(BatcherOptions {
                protocols: vec![BatchingProtocol::Prom],
                pending_rows_flush_interval: Duration::from_millis(5),
                ..Default::default()
            })
            .build()
            .await;
        let instance = standalone.fe_instance();
        let options = standalone.opts.clone();
        let services = Services::new(options.clone(), instance.clone(), Plugins::default());
        let server = services
            .http_server_builder(
                &options.frontend_options(),
                services.server_memory_limiter.clone(),
            )
            .build();
        let client = TestClient::new(server.build(server.make_app()).unwrap()).await;
        let body = prom_store::snappy_compress(
            &WriteRequest {
                timeseries: vec![TimeSeries {
                    labels: vec![
                        Label {
                            name: "__name__".into(),
                            value: "no_auto_create".into(),
                        },
                        Label {
                            name: "job".into(),
                            value: "a".into(),
                        },
                    ],
                    samples: vec![Sample {
                        value: 1.0,
                        timestamp: 1000,
                    }],
                    ..Default::default()
                }],
                ..Default::default()
            }
            .encode_to_vec(),
        )
        .unwrap();
        let count_tables = async || {
            let output = instance
                .do_query(
                    "SELECT table_name FROM information_schema.tables WHERE table_schema = 'public' \
                     AND table_name IN ('greptime_physical_table', 'no_auto_create')",
                    QueryContext::arc(),
                )
                .await
                .remove(0)
                .unwrap();
            let OutputData::Stream(stream) = output.data else {
                unreachable!()
            };
            common_recordbatch::RecordBatches::try_collect(stream)
                .await
                .unwrap()
                .iter()
                .map(|batch| batch.num_rows())
                .sum::<usize>()
        };

        // First the physical table is missing, then only the logical table.
        for create_physical in [false, true] {
            if create_physical {
                instance
                    .do_query(
                        "CREATE TABLE greptime_physical_table (greptime_timestamp TIMESTAMP(3) TIME INDEX, \
                         greptime_value DOUBLE) ENGINE=metric WITH ('physical_metric_table'='')",
                        QueryContext::arc(),
                    )
                    .await
                    .remove(0)
                    .unwrap();
            }
            let response = client
                .post("/v1/prometheus/write")
                .header("content-type", "application/x-protobuf")
                .header("content-encoding", "snappy")
                .body(body.clone())
                .send()
                .await;
            assert!(!response.status().is_success(), "{}", response.text().await);
            assert_eq!(count_tables().await, usize::from(create_physical));
        }
    }

    /// Regression test for <https://github.com/GreptimeTeam/greptimedb/issues/9231>:
    /// prometheus remote write/read against a physical metric table
    /// pre-created with a non-millisecond time index. Millisecond samples are
    /// converted to the physical table's unit on write (lossless widening,
    /// truncating narrowing) and narrowed back to milliseconds on remote read.
    async fn test_prom_store_remote_rw_non_millisecond_physical_table(
        instance: &Arc<Instance>,
        sql_ts_type: &str,
        expected_unit: TimeUnit,
        expected_first: i64,
        expected_second: i64,
    ) {
        let db = "prometheus_non_ms";
        let ctx = Arc::new(QueryContext::with(DEFAULT_CATALOG_NAME, db));
        assert!(
            SqlQueryHandler::do_query(
                instance.as_ref(),
                &format!("CREATE DATABASE IF NOT EXISTS {db}"),
                ctx.clone(),
            )
            .await
            .first()
            .unwrap()
            .is_ok()
        );

        let mut output = instance
            .do_query(
                &format!(
                    "CREATE TABLE greptime_physical_table (\
                 greptime_timestamp {sql_ts_type} NOT NULL, \
                 greptime_value DOUBLE NULL, \
                 TIME INDEX (greptime_timestamp)) \
                 ENGINE = metric WITH ('physical_metric_table' = 'true')"
                ),
                ctx.clone(),
            )
            .await;
        assert!(output.remove(0).is_ok());

        let write_request = WriteRequest {
            timeseries: vec![prom_store::mock_timeseries()[0].clone()],
            ..Default::default()
        };
        let (row_inserts, _) = to_grpc_row_insert_requests(&write_request).unwrap();
        instance
            .write(row_inserts, ctx.clone(), true)
            .await
            .unwrap();

        let read_request = ReadRequest {
            queries: vec![Query {
                start_timestamp_ms: 1000,
                end_timestamp_ms: 2000,
                matchers: vec![LabelMatcher {
                    name: prom_store::METRIC_NAME_LABEL.to_string(),
                    value: "metric1".to_string(),
                    r#type: 0,
                }],
                ..Default::default()
            }],
            ..Default::default()
        };
        let resp = instance.read(read_request, ctx.clone()).await.unwrap();
        let body = prom_store::snappy_decompress(&resp.body).unwrap();
        let read_response = ReadResponse::decode(&body[..]).unwrap();
        assert_eq!(1, read_response.results.len());
        assert_eq!(1, read_response.results[0].timeseries.len());
        let timeseries = &read_response.results[0].timeseries[0];
        assert_eq!(
            timeseries.samples,
            vec![
                Sample {
                    value: 1.0,
                    timestamp: 1000,
                },
                Sample {
                    value: 2.0,
                    timestamp: 2000,
                },
            ]
        );

        // The stored timestamps keep the physical table's time index unit.
        let mut output = instance
            .do_query("SELECT greptime_timestamp FROM metric1", ctx.clone())
            .await;
        let OutputData::Stream(stream) = output.remove(0).unwrap().data else {
            unreachable!()
        };
        let batches = common_recordbatch::RecordBatches::try_collect(stream)
            .await
            .unwrap()
            .take();
        assert_eq!(batches[0].num_rows(), 2);
        let ts_column = batches[0].column(0);
        assert_eq!(
            ts_column.data_type(),
            &DataType::Timestamp(expected_unit, None),
            "unexpected time index type"
        );
        let stored = |row: usize| match expected_unit {
            TimeUnit::Second => ts_column.as_primitive::<TimestampSecondType>().value(row),
            TimeUnit::Millisecond => ts_column
                .as_primitive::<TimestampMillisecondType>()
                .value(row),
            TimeUnit::Microsecond => ts_column
                .as_primitive::<TimestampMicrosecondType>()
                .value(row),
            TimeUnit::Nanosecond => ts_column
                .as_primitive::<TimestampNanosecondType>()
                .value(row),
        };
        assert_eq!(stored(0), expected_first);
        assert_eq!(stored(1), expected_second);

        // Negative, non-aligned timestamps must floor towards negative
        // infinity on remote read, matching `Timestamp::convert_to` on the
        // ingestion path: -1001us/-1001000ns -> -2ms, not -1ms.
        if matches!(expected_unit, TimeUnit::Microsecond | TimeUnit::Nanosecond) {
            let (ts_datatype, negative_value) = if expected_unit == TimeUnit::Microsecond {
                (
                    ColumnDataType::TimestampMicrosecond,
                    ValueData::TimestampMicrosecondValue(-1001),
                )
            } else {
                (
                    ColumnDataType::TimestampNanosecond,
                    ValueData::TimestampNanosecondValue(-1_001_000),
                )
            };
            let negative_request = RowInsertRequests {
                inserts: vec![RowInsertRequest {
                    table_name: "metric1".to_string(),
                    rows: Some(Rows {
                        schema: vec![
                            api::v1::ColumnSchema {
                                column_name: "greptime_timestamp".to_string(),
                                datatype: ts_datatype as i32,
                                semantic_type: SemanticType::Timestamp as i32,
                                datatype_extension: None,
                                options: None,
                            },
                            api::v1::ColumnSchema {
                                column_name: "greptime_value".to_string(),
                                datatype: ColumnDataType::Float64 as i32,
                                semantic_type: SemanticType::Field as i32,
                                datatype_extension: None,
                                options: None,
                            },
                            api::v1::ColumnSchema {
                                column_name: "job".to_string(),
                                datatype: ColumnDataType::String as i32,
                                semantic_type: SemanticType::Tag as i32,
                                datatype_extension: None,
                                options: None,
                            },
                        ],
                        rows: vec![Row {
                            values: vec![
                                Value {
                                    value_data: Some(negative_value),
                                },
                                Value {
                                    value_data: Some(ValueData::F64Value(3.0)),
                                },
                                Value {
                                    value_data: Some(ValueData::StringValue("spark".to_string())),
                                },
                            ],
                        }],
                    }),
                }],
            };
            instance
                .write(negative_request, ctx.clone(), true)
                .await
                .unwrap();

            let read_request = ReadRequest {
                queries: vec![Query {
                    start_timestamp_ms: -2,
                    end_timestamp_ms: 0,
                    matchers: vec![LabelMatcher {
                        name: prom_store::METRIC_NAME_LABEL.to_string(),
                        value: "metric1".to_string(),
                        r#type: 0,
                    }],
                    ..Default::default()
                }],
                ..Default::default()
            };
            let resp = instance.read(read_request, ctx.clone()).await.unwrap();
            let body = prom_store::snappy_decompress(&resp.body).unwrap();
            let read_response = ReadResponse::decode(&body[..]).unwrap();
            assert_eq!(1, read_response.results.len());
            assert_eq!(
                read_response.results[0].timeseries[0].samples,
                vec![Sample {
                    value: 3.0,
                    timestamp: -2,
                }],
                "remote read must floor negative non-aligned timestamps"
            );
        }
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn test_standalone_prom_store_write_existing_logical_table_of_other_physical_unit() {
        common_telemetry::init_default_ut_logging();
        let standalone = GreptimeDbStandaloneBuilder::new(
            "test_prom_store_write_existing_logical_other_physical_unit",
        )
        .build()
        .await;
        let instance = standalone.fe_instance();

        // Two physical metric tables with different time index units.
        let db = "prometheus_mixed_units";
        let ctx = Arc::new(QueryContext::with(DEFAULT_CATALOG_NAME, db));
        assert!(
            SqlQueryHandler::do_query(
                instance.as_ref(),
                &format!("CREATE DATABASE IF NOT EXISTS {db}"),
                ctx.clone(),
            )
            .await
            .first()
            .unwrap()
            .is_ok()
        );
        let mut output = instance
            .do_query(
                "CREATE TABLE phy_us (greptime_timestamp TIMESTAMP(6) NOT NULL, \
                 greptime_value DOUBLE NULL, TIME INDEX (greptime_timestamp)) \
                 ENGINE = metric WITH ('physical_metric_table' = 'true')",
                ctx.clone(),
            )
            .await;
        assert!(output.remove(0).is_ok());

        // First create the logical table `shared_metric` on the default
        // (millisecond) physical table.
        let shared_series = TimeSeries {
            labels: vec![
                Label {
                    name: prom_store::METRIC_NAME_LABEL.to_string(),
                    value: "shared_metric".to_string(),
                },
                Label {
                    name: "job".to_string(),
                    value: "demo".to_string(),
                },
            ],
            samples: vec![Sample {
                value: 1.0,
                timestamp: 1000,
            }],
            ..Default::default()
        };
        let (row_inserts, _) = to_grpc_row_insert_requests(&WriteRequest {
            timeseries: vec![shared_series.clone()],
            ..Default::default()
        })
        .unwrap();
        instance
            .write(row_inserts, ctx.clone(), true)
            .await
            .unwrap();

        // Now select the microsecond physical table while writing to BOTH the
        // existing millisecond `shared_metric` (bound to the default physical
        // table) and a new table: the existing table's request must keep the
        // millisecond unit, and only the new table uses microsecond.
        let mut hint_ctx = QueryContext::with(DEFAULT_CATALOG_NAME, db);
        hint_ctx.set_extension(PHYSICAL_TABLE_PARAM, "phy_us".to_string());
        let hint_ctx = Arc::new(hint_ctx);
        let (row_inserts, _) = to_grpc_row_insert_requests(&WriteRequest {
            timeseries: vec![
                TimeSeries {
                    samples: vec![Sample {
                        value: 1.5,
                        timestamp: 1500,
                    }],
                    ..shared_series
                },
                TimeSeries {
                    labels: vec![
                        Label {
                            name: prom_store::METRIC_NAME_LABEL.to_string(),
                            value: "fresh_us_metric".to_string(),
                        },
                        Label {
                            name: "job".to_string(),
                            value: "demo".to_string(),
                        },
                    ],
                    samples: vec![Sample {
                        value: 2.5,
                        timestamp: 1500,
                    }],
                    ..Default::default()
                },
            ],
            ..Default::default()
        })
        .unwrap();
        instance
            .write(row_inserts, hint_ctx.clone(), true)
            .await
            .unwrap();

        // The existing table keeps its millisecond unit and precision.
        let mut output = instance
            .do_query(
                "SELECT greptime_timestamp FROM shared_metric ORDER BY greptime_timestamp",
                ctx.clone(),
            )
            .await;
        let OutputData::Stream(stream) = output.remove(0).unwrap().data else {
            unreachable!()
        };
        let batches = common_recordbatch::RecordBatches::try_collect(stream)
            .await
            .unwrap()
            .take();
        let shared_ts = batches[0]
            .column(0)
            .as_primitive::<TimestampMillisecondType>();
        assert_eq!((shared_ts.value(0), shared_ts.value(1)), (1000, 1500));

        // The new table is created on the selected physical table with the
        // microsecond unit.
        let mut output = instance
            .do_query(
                "SELECT greptime_timestamp FROM fresh_us_metric",
                ctx.clone(),
            )
            .await;
        let OutputData::Stream(stream) = output.remove(0).unwrap().data else {
            unreachable!()
        };
        let batches = common_recordbatch::RecordBatches::try_collect(stream)
            .await
            .unwrap()
            .take();
        let fresh_ts = batches[0]
            .column(0)
            .as_primitive::<TimestampMicrosecondType>();
        assert_eq!(fresh_ts.value(0), 1_500_000);
    }

    async fn test_prom_store_remote_rw(instance: &Arc<Instance>, physical_table: Option<String>) {
        let write_request = WriteRequest {
            timeseries: prom_store::mock_timeseries(),
            ..Default::default()
        };

        let db = "prometheus";
        let mut ctx = Arc::into_inner(QueryContext::with(DEFAULT_CATALOG_NAME, db).into()).unwrap();

        // set physical table if provided
        if let Some(physical_table) = &physical_table {
            ctx.set_extension(PHYSICAL_TABLE_PARAM.to_string(), physical_table.clone());
        }
        let ctx = Arc::new(ctx);

        assert!(
            SqlQueryHandler::do_query(
                instance.as_ref(),
                "CREATE DATABASE IF NOT EXISTS prometheus",
                ctx.clone(),
            )
            .await
            .first()
            .unwrap()
            .is_ok()
        );

        let (row_inserts, _) = to_grpc_row_insert_requests(&write_request).unwrap();
        instance
            .write(row_inserts, ctx.clone(), true)
            .await
            .unwrap();

        let read_request = ReadRequest {
            queries: vec![
                Query {
                    start_timestamp_ms: 1000,
                    end_timestamp_ms: 2000,
                    matchers: vec![LabelMatcher {
                        name: prom_store::METRIC_NAME_LABEL.to_string(),
                        value: "metric1".to_string(),
                        r#type: 0,
                    }],
                    ..Default::default()
                },
                Query {
                    start_timestamp_ms: 1000,
                    end_timestamp_ms: 3000,
                    matchers: vec![
                        LabelMatcher {
                            name: prom_store::METRIC_NAME_LABEL.to_string(),
                            value: "metric3".to_string(),
                            r#type: 0,
                        },
                        LabelMatcher {
                            name: "app".to_string(),
                            value: "biz".to_string(),
                            r#type: MatcherType::Eq as i32,
                        },
                    ],
                    ..Default::default()
                },
            ],
            ..Default::default()
        };

        let resp = instance.read(read_request, ctx.clone()).await.unwrap();
        assert_eq!(resp.content_type, "application/x-protobuf");
        assert_eq!(resp.content_encoding, "snappy");
        let body = prom_store::snappy_decompress(&resp.body).unwrap();
        let read_response = ReadResponse::decode(&body[..]).unwrap();
        let query_results = read_response.results;
        assert_eq!(2, query_results.len());

        assert_eq!(1, query_results[0].timeseries.len());
        let timeseries = &query_results[0].timeseries[0];

        assert_eq!(
            vec![
                Label {
                    name: prom_store::METRIC_NAME_LABEL.to_string(),
                    value: "metric1".to_string(),
                },
                Label {
                    name: "job".to_string(),
                    value: "spark".to_string(),
                },
            ],
            timeseries.labels
        );

        assert_eq!(
            timeseries.samples,
            vec![
                Sample {
                    value: 1.0,
                    timestamp: 1000,
                },
                Sample {
                    value: 2.0,
                    timestamp: 2000,
                }
            ]
        );

        assert_eq!(1, query_results[1].timeseries.len());
        let timeseries = &query_results[1].timeseries[0];

        assert_eq!(
            vec![
                Label {
                    name: prom_store::METRIC_NAME_LABEL.to_string(),
                    value: "metric3".to_string(),
                },
                Label {
                    name: "app".to_string(),
                    value: "biz".to_string(),
                },
                Label {
                    name: "idc".to_string(),
                    value: "z002".to_string(),
                },
            ],
            timeseries.labels
        );

        assert_eq!(
            timeseries.samples,
            vec![
                Sample {
                    value: 5.0,
                    timestamp: 1000,
                },
                Sample {
                    value: 6.0,
                    timestamp: 2000,
                },
                Sample {
                    value: 7.0,
                    timestamp: 3000,
                }
            ]
        );

        instance
            .do_query(
                "CREATE TABLE invalid_metric (ts TIMESTAMP TIME INDEX, a DOUBLE, b DOUBLE)",
                ctx.clone(),
            )
            .await[0]
            .as_ref()
            .unwrap();
        let server = HttpServerBuilder::new(HttpOptions::default())
            .with_prom_handler(
                instance.clone(),
                None,
                true,
                false,
                Default::default(),
                None,
            )
            .build();
        let client = TestClient::new(server.build(server.make_app()).unwrap()).await;

        // Cover missing schemas/catalogs and each database label alias.
        for (selector, database) in [
            ("__schema__", "unknown_schema"),
            ("__database__", "unknown_catalog-prometheus"),
            ("x_greptime_database", "unknown_catalog-information_schema"),
        ] {
            let mut query = remote_query("missing_metric");
            query.matchers.push(LabelMatcher {
                name: selector.to_string(),
                value: database.to_string(),
                r#type: MatcherType::Eq as i32,
            });
            let response = post_remote_read(&client, vec![query]).await;
            assert_eq!(response.status(), 200, "{selector}={database}");
            let body = prom_store::snappy_decompress(&response.bytes().await).unwrap();
            let response = ReadResponse::decode(&body[..]).unwrap();
            assert_eq!(response.results.len(), 1);
            assert!(response.results[0].timeseries.is_empty());
        }

        // Matcher syntax must be checked even when the metric does not exist.
        for metric in ["metric1", "missing_metric"] {
            for (matcher_type, value, expected_status) in [
                (99, "spark", 400),
                (MatcherType::Re as i32, "[", 400),
                (MatcherType::Nre as i32, "[", 400),
                (MatcherType::Eq as i32, "[", 200),
                (MatcherType::Neq as i32, "[", 200),
                (MatcherType::Re as i32, "spark", 200),
                (MatcherType::Nre as i32, "api.*", 200),
                (MatcherType::Re as i32, "(?x) spark", 200),
                (MatcherType::Nre as i32, "(?x) spark", 200),
                (MatcherType::Re as i32, "(?x) spark # comment", 400),
                (MatcherType::Nre as i32, "(?x) spark # comment", 400),
                (MatcherType::Re as i32, "a)|(?:b", 400),
                (MatcherType::Nre as i32, "a)|(?:b", 400),
            ] {
                let mut query = remote_query(metric);
                query.matchers.push(LabelMatcher {
                    name: "job".to_string(),
                    value: value.to_string(),
                    r#type: matcher_type,
                });
                let response = post_remote_read(&client, vec![query]).await;
                assert_eq!(
                    response.status().as_u16(),
                    expected_status,
                    "metric={metric}, type={matcher_type}, value={value}"
                );
            }
        }

        // Missing metrics must retain their result slots in multi-query responses.
        for metrics in [
            vec!["missing_metric"],
            vec!["missing_metric", "another_missing_metric"],
            vec![
                "missing_metric",
                "metric1",
                "missing_metric",
                "metric3",
                "missing_metric",
            ],
            vec!["missing_metric", "invalid_metric"],
        ] {
            let queries = metrics.iter().map(|metric| remote_query(metric)).collect();
            let response = post_remote_read(&client, queries).await;
            if metrics.contains(&"invalid_metric") {
                assert!(!response.status().is_success());
                assert!(response.text().await.contains("Ambiguous value column"));
                continue;
            }
            assert_eq!(response.status(), 200, "{}", response.text().await);
            assert_eq!(response.headers()["content-type"], "application/x-protobuf");
            assert_eq!(response.headers()["content-encoding"], "snappy");
            let body = prom_store::snappy_decompress(&response.bytes().await).unwrap();
            let response = ReadResponse::decode(&body[..]).unwrap();
            assert_eq!(response.results.len(), metrics.len());
            for (result, metric) in response.results.iter().zip(metrics) {
                if metric.ends_with("missing_metric") {
                    assert!(result.timeseries.is_empty());
                    continue;
                }
                assert!(!result.timeseries.is_empty());
                for series in &result.timeseries {
                    assert!(series.labels.iter().any(|label| {
                        label.name == prom_store::METRIC_NAME_LABEL && label.value == metric
                    }));
                    assert_eq!(series.samples.len(), 2);
                }
            }
        }

        // check physical table if provided
        if let Some(physical_table) = physical_table {
            let sql = format!("DESC TABLE {physical_table};");
            instance.do_query(&sql, ctx).await[0].as_ref().unwrap();
        }
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn test_standalone_native_histogram_remote_read() {
        let standalone =
            GreptimeDbStandaloneBuilder::new("standalone_native_histogram_remote_read")
                .build()
                .await;
        check_native_histogram_remote_read(standalone.fe_instance()).await;
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn test_distributed_native_histogram_remote_read() {
        let cluster =
            tests::create_distributed_instance("distributed_native_histogram_remote_read").await;
        check_native_histogram_remote_read(&cluster.frontend()).await;
    }

    async fn check_native_histogram_remote_read(instance: &Arc<Instance>) {
        use api::greptime_proto::io::prometheus::write::v2::{
            Histogram,
            histogram::{Count, ZeroCount},
        };
        use common_query::native_histogram::{
            encode_native_histogram, native_histogram_column_schema,
        };
        use servers::prom_remote_write::v2::test_util as remote_write_v2;

        let ctx = Arc::new(QueryContext::with(DEFAULT_CATALOG_NAME, "prometheus"));
        instance
            .do_query("CREATE DATABASE prometheus", ctx.clone())
            .await
            .remove(0)
            .unwrap();
        let server = HttpServerBuilder::new(HttpOptions::default())
            .with_prom_handler(
                instance.clone(),
                None,
                true,
                false,
                Default::default(),
                None,
            )
            .build();
        let client = TestClient::new(server.build(server.make_app()).unwrap()).await;
        let large = (1u64 << 53) + 1;
        let histograms = vec![
            Histogram {
                count: Some(Count::CountInt(6)),
                timestamp: 1000,
                positive_spans: vec![api::greptime_proto::io::prometheus::write::v2::BucketSpan {
                    offset: 0,
                    length: 3,
                }],
                positive_deltas: vec![1, 2, -1],
                sum: 10.0,
                ..Default::default()
            },
            Histogram {
                count: Some(Count::CountInt(large)),
                zero_count: Some(ZeroCount::ZeroCountInt(large)),
                timestamp: 2000,
                ..Default::default()
            },
            Histogram {
                count: Some(Count::CountFloat(6.0)),
                zero_count: Some(ZeroCount::ZeroCountFloat(0.5)),
                positive_spans: vec![api::greptime_proto::io::prometheus::write::v2::BucketSpan {
                    offset: 3,
                    length: 2,
                }],
                positive_counts: vec![2.0, 3.5],
                timestamp: 3000,
                ..Default::default()
            },
            Histogram {
                count: Some(Count::CountInt(0)),
                sum: f64::from_bits(0x7ff0_0000_0000_0002),
                timestamp: 4000,
                ..Default::default()
            },
        ];
        let request = remote_write_v2::request_with_labels_and_histograms(
            vec![(prom_store::METRIC_NAME_LABEL, "latency"), ("job", "api")],
            histograms,
        );
        let response = client
            .post("/v1/prometheus/write?db=prometheus")
            .header(
                "content-type",
                "application/x-protobuf;proto=io.prometheus.write.v2.Request",
            )
            .header("content-encoding", "snappy")
            .body(prom_store::snappy_compress(&request.encode_to_vec()).unwrap())
            .send()
            .await;
        assert_eq!(response.status(), 204, "{}", response.text().await);
        let (scalar, _) = to_grpc_row_insert_requests(&WriteRequest {
            timeseries: vec![prom_store::mock_timeseries()[0].clone()],
            ..Default::default()
        })
        .unwrap();
        instance.write(scalar, ctx.clone(), true).await.unwrap();

        for flushed in [false, true] {
            if flushed {
                instance
                    .do_query("ADMIN FLUSH_TABLE('latency')", ctx.clone())
                    .await
                    .remove(0)
                    .unwrap();
            }
            for accepted_response_types in [vec![], vec![0], vec![1, 0]] {
                let mut query = remote_query("latency");
                query.end_timestamp_ms = 4000;
                query.matchers.push(LabelMatcher {
                    name: "job".to_string(),
                    value: "api".to_string(),
                    r#type: MatcherType::Eq as i32,
                });
                let mut empty = query.clone();
                empty.start_timestamp_ms = 5000;
                empty.end_timestamp_ms = 6000;
                let mut hinted = query.clone();
                hinted.end_timestamp_ms = 3000;
                hinted.hints = Some(api::prom_store::remote::ReadHints {
                    start_ms: 2000,
                    end_ms: 5000,
                    ..Default::default()
                });
                let mut disjoint = query.clone();
                disjoint.hints = Some(api::prom_store::remote::ReadHints {
                    start_ms: 5000,
                    end_ms: 6000,
                    ..Default::default()
                });
                let request = ReadRequest {
                    queries: vec![
                        remote_query("metric1"),
                        query,
                        remote_query("missing_metric"),
                        empty,
                        hinted,
                        disjoint,
                    ],
                    accepted_response_types,
                };
                let response = client
                    .post("/v1/prometheus/read?db=prometheus")
                    .body(prom_store::snappy_compress(&request.encode_to_vec()).unwrap())
                    .send()
                    .await;
                assert_eq!(response.status(), 200, "{}", response.text().await);
                assert_eq!(response.headers()["content-type"], "application/x-protobuf");
                assert_eq!(response.headers()["content-encoding"], "snappy");
                let body = prom_store::snappy_decompress(&response.bytes().await).unwrap();
                let response = ReadResponse::decode(body.as_slice()).unwrap();
                assert_eq!(response.results.len(), 6);
                assert!(!response.results[0].timeseries[0].samples.is_empty());
                assert!(response.results[2].timeseries.is_empty());
                assert!(response.results[3].timeseries.is_empty());
                let series = &response.results[1].timeseries[0];
                assert_eq!(
                    series.labels,
                    vec![
                        Label {
                            name: "__name__".to_string(),
                            value: "latency".to_string()
                        },
                        Label {
                            name: "job".to_string(),
                            value: "api".to_string()
                        }
                    ]
                );
                assert_eq!(series.histograms.len(), 4);
                assert_eq!(series.histograms[0].positive_deltas, vec![1, 2, -1]);
                assert_eq!(series.histograms[2].positive_counts, vec![2.0, 3.5]);
                assert_eq!(
                    series.histograms[1].count,
                    Some(api::prom_store::remote::histogram::Count::CountInt(large))
                );
                assert_eq!(
                    series.histograms[1].zero_count,
                    Some(api::prom_store::remote::histogram::ZeroCount::ZeroCountInt(
                        large
                    ))
                );
                assert_eq!(
                    series.histograms[2].count,
                    Some(api::prom_store::remote::histogram::Count::CountFloat(6.0))
                );
                assert_eq!(series.histograms[3].sum.to_bits(), 0x7ff0_0000_0000_0002);
                let hinted_series = &response.results[4].timeseries[0];
                assert_eq!(hinted_series.labels, series.labels);
                assert_eq!(hinted_series.histograms, series.histograms[1..3]);
                assert!(response.results[5].timeseries.is_empty());
            }
        }
        let response = client
            .post("/v1/prometheus/read?db=prometheus")
            .body(
                prom_store::snappy_compress(
                    &ReadRequest {
                        queries: vec![remote_query("latency")],
                        accepted_response_types: vec![1],
                    }
                    .encode_to_vec(),
                )
                .unwrap(),
            )
            .send()
            .await;
        assert!(!response.status().is_success());
        assert!(
            response
                .text()
                .await
                .contains("does not support any of the requested response types")
        );

        // Typed inserts supply sub-millisecond pre-epoch times that neither OTLP
        // nor millisecond Remote Write can express, and use a legacy field name.
        for (table, datatype, timestamp) in [
            (
                "legacy_us",
                ColumnDataType::TimestampMicrosecond,
                ValueData::TimestampMicrosecondValue(-1001),
            ),
            (
                "legacy_ns",
                ColumnDataType::TimestampNanosecond,
                ValueData::TimestampNanosecondValue(-1_001_000),
            ),
        ] {
            let mut histogram_schema = native_histogram_column_schema().unwrap();
            histogram_schema.column_name = "payload".to_string();
            let histogram = encode_native_histogram(&Histogram {
                count: Some(Count::CountInt(large)),
                zero_count: Some(ZeroCount::ZeroCountInt(large)),
                ..Default::default()
            })
            .unwrap();
            instance
                .write(
                    RowInsertRequests {
                        inserts: vec![RowInsertRequest {
                            table_name: table.to_string(),
                            rows: Some(Rows {
                                schema: vec![
                                    api::v1::ColumnSchema {
                                        column_name: "event_time".to_string(),
                                        datatype: datatype as i32,
                                        semantic_type: SemanticType::Timestamp as i32,
                                        ..Default::default()
                                    },
                                    histogram_schema,
                                ],
                                rows: vec![Row {
                                    values: vec![
                                        Value {
                                            value_data: Some(timestamp),
                                        },
                                        Value {
                                            value_data: Some(histogram),
                                        },
                                    ],
                                }],
                            }),
                        }],
                    },
                    ctx.clone(),
                    false,
                )
                .await
                .unwrap();
            for flushed in [false, true] {
                if flushed {
                    instance
                        .do_query(&format!("ADMIN FLUSH_TABLE('{table}')"), ctx.clone())
                        .await
                        .remove(0)
                        .unwrap();
                }
                let mut query = remote_query(table);
                query.start_timestamp_ms = -2;
                query.end_timestamp_ms = 0;
                let response = post_remote_read(&client, vec![query]).await;
                assert_eq!(response.status(), 200, "{}", response.text().await);
                let body = prom_store::snappy_decompress(&response.bytes().await).unwrap();
                let response = ReadResponse::decode(body.as_slice()).unwrap();
                let series = &response.results[0].timeseries[0];
                assert_eq!(series.labels.len(), 1);
                assert_eq!(series.histograms[0].timestamp, -2);
                assert_eq!(
                    series.histograms[0].count,
                    Some(api::prom_store::remote::histogram::Count::CountInt(large))
                );
            }
        }
        // Bypass ingestion's histogram codec to exercise whole-request failure.
        let ValueData::StructValue(mut malformed) =
            encode_native_histogram(&Histogram::default()).unwrap()
        else {
            unreachable!()
        };
        malformed.items[14].value_data = Some(ValueData::F64Value(0.0));
        instance
            .write(
                RowInsertRequests {
                    inserts: vec![RowInsertRequest {
                        table_name: "malformed_histogram".to_string(),
                        rows: Some(Rows {
                            schema: vec![
                                api::v1::ColumnSchema {
                                    column_name: "ts".to_string(),
                                    datatype: ColumnDataType::TimestampMillisecond as i32,
                                    semantic_type: SemanticType::Timestamp as i32,
                                    ..Default::default()
                                },
                                native_histogram_column_schema().unwrap(),
                            ],
                            rows: vec![Row {
                                values: vec![
                                    Value {
                                        value_data: Some(ValueData::TimestampMillisecondValue(
                                            1000,
                                        )),
                                    },
                                    Value {
                                        value_data: Some(ValueData::StructValue(malformed)),
                                    },
                                ],
                            }],
                        }),
                    }],
                },
                ctx.clone(),
                false,
            )
            .await
            .unwrap();
        for queries in [
            vec![remote_query("metric1"), remote_query("malformed_histogram")],
            vec![remote_query("malformed_histogram"), remote_query("metric1")],
        ] {
            let response = post_remote_read(&client, queries).await;
            assert_eq!(response.status(), 500);
        }
    }

    fn remote_query(metric: &str) -> Query {
        Query {
            start_timestamp_ms: 1000,
            end_timestamp_ms: 2000,
            matchers: vec![LabelMatcher {
                name: prom_store::METRIC_NAME_LABEL.to_string(),
                value: metric.to_string(),
                r#type: MatcherType::Eq as i32,
            }],
            ..Default::default()
        }
    }

    async fn post_remote_read(client: &TestClient, queries: Vec<Query>) -> TestResponse {
        let request = ReadRequest {
            queries,
            ..Default::default()
        };
        client
            .post("/v1/prometheus/read?db=prometheus")
            .body(prom_store::snappy_compress(&request.encode_to_vec()).unwrap())
            .send()
            .await
    }
}
