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
use std::io::Write;
use std::str::FromStr;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use api::greptime_proto::io::prometheus::write::v2::histogram::{Count, ZeroCount};
use api::greptime_proto::io::prometheus::write::v2::metadata::MetricType as RemoteWriteV2MetricType;
use api::greptime_proto::io::prometheus::write::v2::{
    BucketSpan, Histogram, Metadata as RemoteWriteV2Metadata, Request as RemoteWriteV2Request,
    Sample as RemoteWriteV2Sample, TimeSeries as RemoteWriteV2TimeSeries,
};
use api::prom_store::remote::label_matcher::Type as MatcherType;
use api::prom_store::remote::{
    Label, LabelMatcher, Query, ReadRequest, ReadResponse, Sample, TimeSeries, WriteRequest,
};
use api::v1::RowInsertRequests;
use auth::{UserProviderRef, user_provider_from_option};
use axum::http::{HeaderMap, HeaderName, HeaderValue, StatusCode};
use base64::prelude::{BASE64_STANDARD, Engine as _};
use chrono::Utc;
use cmd::options::GreptimeOptions;
use common_base::Plugins;
use common_catalog::consts::{
    DEFAULT_PRIVATE_SCHEMA_NAME, TRACE_TABLE_NAME, metrics_native_histogram_table_name,
    trace_operations_table_name, trace_services_table_name,
};
use common_config::Configurable;
use common_error::status_code::StatusCode as ErrorCode;
use common_frontend::slow_query_event::{
    SLOW_QUERY_TABLE_NAME, SLOW_QUERY_TABLE_QUERY_COLUMN_NAME,
};
use common_memory_manager::OnExhaustedPolicy;
use common_meta::kv_backend::memory::MemoryKvBackend;
use common_options::plugin_options::StandaloneFlag;
use common_query::prelude::{GREPTIME_TEMPORALITY_DELTA, OTLP_AGGREGATION_TEMPORALITY_LABEL};
use datafusion::common::{DFSchema, ToDFSchema};
use datafusion::logical_expr::{EmptyRelation, LogicalPlan};
use datafusion::physical_plan::metrics::MetricValue;
use datafusion::physical_plan::{ExecutionPlan, ExecutionPlanProperties};
use datatypes::arrow::array::{
    Array as _, Float64Array, StringArray, StringViewArray, TimestampMillisecondArray,
};
use datatypes::arrow::datatypes::{DataType, SchemaRef, TimeUnit};
use datatypes::series::samples::{SampleRef, SeriesSchema};
use datatypes::series::time::{EvalGrid, GridSpec};
use flate2::Compression;
use flate2::write::GzEncoder;
use frontend::instance::Instance;
use futures::TryStreamExt;
use log_query::{AggFunc, Context, Limit, LogExpr, LogQuery, TimeFilter};
use loki_proto::logproto::{EntryAdapter, LabelPairAdapter, PushRequest, StreamAdapter};
use loki_proto::prost_types::Timestamp;
use meta_srv::bootstrap::MetasrvInstance;
use meta_srv::metasrv::MetasrvOptions;
use meta_srv::metasrv::builder::MetasrvBuilder;
use opentelemetry_proto::tonic::collector::logs::v1::ExportLogsServiceRequest;
use opentelemetry_proto::tonic::collector::metrics::v1::{
    ExportMetricsServiceRequest, ExportMetricsServiceResponse,
};
use opentelemetry_proto::tonic::collector::trace::v1::{
    ExportTraceServiceRequest, ExportTraceServiceResponse,
};
use pipeline::{
    GREPTIME_INTERNAL_TRACE_PIPELINE_V1_NAME, GREPTIME_INTERNAL_TRACE_PIPELINE_V2_NAME,
};
use prost::Message;
use query::options::QueryOptions;
use query::parser::PromQuery;
use query::physical_wrapper::{PhysicalPlanWrapper, PhysicalPlanWrapperRef};
use rstest_reuse::apply;
use serde_json::{Value, json};
use servers::http::handler::HealthResponse;
use servers::http::header::constants::{
    GREPTIME_LOG_EXTRACT_KEYS_HEADER_NAME, GREPTIME_LOG_TABLE_NAME_HEADER_NAME,
    GREPTIME_PIPELINE_NAME_HEADER_NAME,
};
use servers::http::header::{GREPTIME_DB_HEADER_NAME, GREPTIME_TIMEZONE_HEADER_NAME};
use servers::http::otlp::GoogleRpcStatus;
use servers::http::prometheus::{
    Column, PromQueryResult, PrometheusJsonResponse, PrometheusResponse,
};
use servers::http::result::error_result::ErrorResponse;
use servers::http::result::greptime_result_v1::GreptimedbV1Response;
use servers::http::result::influxdb_result_v1::{InfluxdbOutput, InfluxdbV1Response};
use servers::http::test_helpers::{TestClient, TestResponse};
use servers::http::{GreptimeQueryOutput, HttpOptions, HttpServerBuilder};
use servers::interceptor::{PromQueryInterceptor, PromQueryInterceptorRef};
use servers::prom_remote_write::v2::test_util as remote_write_v2;
use servers::prom_remote_write::validation::PromValidationMode;
use servers::prom_store::{self, mock_timeseries_new_label};
use servers::query_handler::sql::SqlQueryHandler;
use servers::request_memory_limiter::ServerMemoryLimiter;
use session::context::{QueryContextBuilder, QueryContextRef};
use standalone::options::StandaloneOptions;
use table::table_name::TableName;
use tests_integration::test_util::{
    MockInstanceImpl, StorageType, TestGuard, assert_wal_delta, build_test_prom_server,
    execute_sql_and_expect, setup_test_http_app, setup_test_http_app_with_frontend,
    setup_test_http_app_with_frontend_and_custom_options,
    setup_test_http_app_with_frontend_and_slow_query_threshold,
    setup_test_http_app_with_frontend_and_user_provider, setup_test_prom_app_with_frontend,
    setup_test_prom_app_with_frontend_and_memory_limiter,
    setup_test_prom_app_with_frontend_batched,
};
use urlencoding::encode;
use yaml_rust::YamlLoader;

use crate::both_deployment_cases;
use crate::event_recorder_test_util::assert_procedure_actor_by_table;

/// Registers tests that exercise nothing below the HTTP layer, so running them
/// against a remote object store only pays bucket setup and teardown.
#[macro_export]
macro_rules! http_local_tests {
    ($($(#[$meta:meta])* $test:ident),*,) => {
        mod integration_http_local_test {
            $(
                #[tokio::test(flavor = "multi_thread")]
                $(
                    #[$meta]
                )*
                async fn $test() {
                    let store_type = tests_integration::test_util::StorageType::File;
                    // Support both unit tests and fallible tests without discarding errors.
                    let result = $crate::http::$test(store_type).await;
                    assert_eq!(
                        std::process::Termination::report(result),
                        std::process::ExitCode::SUCCESS,
                    );
                }
            )*
        }
    };
}

#[macro_export]
macro_rules! http_test {
    ($service:ident, $($(#[$meta:meta])* $test:ident),*,) => {
        paste::item! {
            mod [<integration_http_ $service:lower _test>] {
                $(
                    #[tokio::test(flavor = "multi_thread")]
                    $(
                        #[$meta]
                    )*
                    async fn [< $test >]() {
                        let store_type = tests_integration::test_util::StorageType::$service;
                        if store_type.test_on() {
                            // Support both unit tests and fallible tests without discarding errors.
                            let result = $crate::http::$test(store_type).await;
                            assert_eq!(
                                std::process::Termination::report(result),
                                std::process::ExitCode::SUCCESS,
                            );
                        }
                    }
                )*
            }
        }
    };
}

#[macro_export]
macro_rules! http_tests {
     ($($service:ident),*) => {
        $(
            http_test!(
                $service,

                test_http_auth,
                test_sql_api,
                test_http_analyze_stream_tql,
                test_http_analyze_stream_scan_diagnostics,
                test_http_sql_slow_query,
                test_prometheus_promql_api,
                test_prometheus_native_promql_route,
                test_prometheus_native_query_range_scalar,
                test_prometheus_native_bare_selector_mixed_fields_and_units,
                test_native_promql_route_plans_the_query,
                test_promql_over_non_millisecond_physical_tables,
                test_prometheus_label_replace_response,
                test_prom_http_api,
                test_prom_remote_compression_bomb_rejected,
                test_prom_remote_write_decoded_body_charged,
                test_influxdb_write_decoded_body_charged,
                test_config_api,
                test_dashboard_api,
                test_prometheus_remote_write,
                test_prometheus_remote_write_v2,
                test_prometheus_remote_write_v2_native_histogram,
                test_remote_write_v2_histogram_prometheus_native_route,
                test_remote_write_v2_histogram_float_prefix_native_route,
                test_remote_write_v2_histogram_count_and_group_native_route,
                test_remote_write_v2_histogram_sum_over_range,
                test_remote_write_v2_histogram_sum_and_avg_native_route,
                test_remote_write_v2_histogram_avg_native_partitions,
                test_remote_write_v2_histogram_multi_input_aggregate_native_route,
                test_remote_write_v2_histogram_sum_incompatible_layouts_warns,
                test_remote_write_v2_histogram_fold_above_split_native_route,
                test_remote_write_v2_histogram_delta_temporality_native_route,
                test_remote_write_v2_histogram_native_annotations,
                test_remote_write_v2_histogram_native_arithmetic,
                test_remote_write_v2_histogram_native_composition,
                test_remote_write_v2_histogram_flush_native_consistency,
                test_remote_write_v2_histogram_native_partitions,
                test_remote_write_v2_histogram_native_range_function,
                test_remote_write_v2_histogram_native_nullable_tag_boundary,
                test_prometheus_remote_write_batched,
                test_prometheus_remote_write_batched_mixed_time_index_units,
                test_narthex_histogram_companion,
                test_narthex_histogram_companion_discovery,
                test_narthex_histogram_companion_exemplars,
                test_narthex_histogram_companion_otlp,
                test_narthex_histogram_companion_concurrent,
                test_narthex_histogram_companion_admin,
                test_narthex_histogram_companion_manual_ddl,
                test_narthex_companion_ignored_without_metric_engine,
                test_prometheus_remote_write_experimental_narthex,
                test_prometheus_narthex_checks_resolved_destinations,
                test_prometheus_labels_series_experimental_narthex,
                test_prometheus_narthex_series_discovery,
                test_prometheus_narthex_metadata_without_samples,
                test_prometheus_narthex_partitioned_metadata,
                test_prometheus_remote_write_batched_interceptor_time_index_units,
                test_prometheus_remote_write_v2_batched_interceptor_time_index_units,
                test_prometheus_remote_write_batched_microsecond_physical_table,
                test_prometheus_remote_write_batched_conflicting_physical_selections,
                test_prometheus_remote_special_labels,
                test_prometheus_remote_write_with_ttl_hint,
                test_prometheus_remote_schema_labels,
                test_prometheus_remote_write_with_pipeline,
                test_vm_proto_remote_write,

                test_pipeline_api,
                test_pipeline_name_in_header,
                test_json_stream_ingestion,
                test_plain_text_ingestion,
                test_pipeline_auto_transform,
                test_pipeline_auto_transform_with_select,
                test_identity_pipeline,
                test_identity_pipeline_with_null_column,
                test_identity_pipeline_with_flatten,
                test_identity_pipeline_with_custom_ts,
                test_pipeline_dispatcher,
                test_pipeline_suffix_template,
                test_pipeline_context,
                test_pipeline_with_vrl,
                test_pipeline_vrl_host_access,
                test_pipeline_ignore_errors_config,
                test_pipeline_with_hint_vrl,
                test_pipeline_one_to_many_vrl,
                test_pipeline_2,
                test_pipeline_skip_error,
                test_pipeline_filter,
                test_pipeline_create_table,
                test_pipeline_index_options,

                test_otlp_metrics_new,
                test_otlp_exponential_histogram,
                test_otlp_metric_translation_strategies,
                test_otlp_metrics_resource_info_conflicts,
                test_otlp_traces_v0,
                test_otlp_traces_v1,
                test_otlp_traces_v2,
                test_otlp_traces_v1_entity_graph,
                test_otlp_logs,
                test_loki_pb_logs,
                test_loki_pb_logs_with_pipeline,
                test_loki_json_logs,
                test_loki_json_logs_with_pipeline,
                test_elasticsearch_logs,
                test_elasticsearch_logs_with_index,
                test_elasticsearch_logs_with_new_field,
                test_elasticsearch_custom_time_index,
                test_elasticsearch_pipeline_version,
                test_elasticsearch_ids,
                test_elasticsearch_v2_pipeline_flatten,
                test_elasticsearch_index_templates,
                test_elasticsearch_bulk_failures,
                test_elasticsearch_client_compat,
                test_splunk_logs,
                test_splunk_raw,
                test_log_query,
                test_jaeger_query_api,
                test_jaeger_v3_query_api,
                test_jaeger_query_api_for_trace_v1,
                test_jaeger_query_api_for_trace_v2,
                test_jaeger_search_limit_returns_latest_traces,

                test_influxdb_write,
                test_influxdb_write_with_hints,
                test_influxdb_write_with_append_mode_hint,
                test_http_memory_limit,
            );
        )*
    };
}

pub async fn test_http_auth(store_type: StorageType) {
    common_telemetry::init_default_ut_logging();

    let user_provider = user_provider_from_option(
        "static_user_provider:cmd:greptime_user=greptime_pwd,readonly_user:ro=readonly_pwd,writeonly_user:wo=writeonly_pwd",
    )
    .unwrap();

    let (app, mut guard) = setup_test_http_app_with_frontend_and_user_provider(
        store_type,
        "sql_api",
        Some(user_provider),
    )
    .await;
    let client = TestClient::new(app).await;

    // 1. no auth
    let res = client
        .get("/v1/sql?db=public&sql=show tables;")
        .send()
        .await;
    assert_eq!(res.status(), StatusCode::UNAUTHORIZED);

    // 2. wrong auth
    let res = client
        .get("/v1/sql?db=public&sql=show tables;")
        .header("Authorization", basic_auth("greptime_user", "wrong_pwd"))
        .send()
        .await;
    assert_eq!(res.status(), StatusCode::UNAUTHORIZED);

    // 3. right auth
    let res = client
        .get("/v1/sql?db=public&sql=show tables;")
        .header("Authorization", basic_auth("greptime_user", "greptime_pwd"))
        .send()
        .await;
    assert_eq!(res.status(), StatusCode::OK);

    // 4. readonly user cannot write
    let res = client
        .get("/v1/sql?db=public&sql=show tables;")
        .header("Authorization", basic_auth("readonly_user", "readonly_pwd"))
        .send()
        .await;
    assert_eq!(res.status(), StatusCode::OK);
    let res = client
        .get("/v1/sql?db=public&sql=create table auth_test(ts timestamp time index);")
        .header("Authorization", basic_auth("readonly_user", "readonly_pwd"))
        .send()
        .await;
    assert_eq!(res.status(), StatusCode::FORBIDDEN);

    // 5. writeonly user cannot read
    let res = client
        .get("/v1/sql?db=public&sql=show tables;")
        .header(
            "Authorization",
            basic_auth("writeonly_user", "writeonly_pwd"),
        )
        .send()
        .await;
    assert_eq!(res.status(), StatusCode::FORBIDDEN);
    let res = client
        .get("/v1/sql?db=public&sql=create table auth_test(ts timestamp time index);")
        .header(
            "Authorization",
            basic_auth("writeonly_user", "writeonly_pwd"),
        )
        .send()
        .await;
    assert_eq!(res.status(), StatusCode::OK);
    let actor_query_client = &client;
    assert_procedure_actor_by_table(
        "create_table",
        "auth_test",
        "writeonly_user",
        |query| async move {
            let res = actor_query_client
                .get(&format!("/v1/sql?db=public&sql={}", encode(&query)))
                .header("Authorization", basic_auth("greptime_user", "greptime_pwd"))
                .send()
                .await;
            let Ok(body) = serde_json::from_str::<GreptimedbV1Response>(&res.text().await) else {
                return false;
            };
            matches!(
                body.output().first(),
                Some(GreptimeQueryOutput::Records(records))
                    if records.rows().first().and_then(|row| row.first()).and_then(Value::as_bool)
                        == Some(true)
            )
        },
    )
    .await;
    let res = client
        .get("/v1/sql?db=public&sql=insert into auth_test values(1);")
        .header(
            "Authorization",
            basic_auth("writeonly_user", "writeonly_pwd"),
        )
        .send()
        .await;
    assert_eq!(res.status(), StatusCode::OK);
    let res = client
        .get("/v1/sql?db=public&sql=select * from auth_test;")
        .header(
            "Authorization",
            basic_auth("writeonly_user", "writeonly_pwd"),
        )
        .send()
        .await;
    assert_eq!(res.status(), StatusCode::FORBIDDEN);

    guard.remove_all().await;
}

fn basic_auth(username: &str, password: &str) -> String {
    format!(
        "basic {}",
        BASE64_STANDARD.encode(format!("{username}:{password}"))
    )
}

fn assert_remote_write_v2_written_headers(headers: &HeaderMap, samples: &str) {
    assert_remote_write_v2_written_headers_with_histograms(headers, samples, "0")
}

fn assert_remote_write_v2_written_headers_with_histograms(
    headers: &HeaderMap,
    samples: &str,
    histograms: &str,
) {
    assert_eq!(
        Some(samples),
        headers
            .get("X-Prometheus-Remote-Write-Samples-Written")
            .map(|x| x.to_str().unwrap())
    );
    assert_eq!(
        Some(histograms),
        headers
            .get("X-Prometheus-Remote-Write-Histograms-Written")
            .map(|x| x.to_str().unwrap())
    );
    assert_eq!(
        Some("0"),
        headers
            .get("X-Prometheus-Remote-Write-Exemplars-Written")
            .map(|x| x.to_str().unwrap())
    );
}

pub async fn test_http_auth_from_standalone_user_provider_config() {
    common_telemetry::init_default_ut_logging();

    let config = tempfile::NamedTempFile::new().unwrap();
    let user_provider = "static_user_provider:cmd:greptime_user=greptime_pwd";
    std::fs::write(
        config.path(),
        format!("user_provider = \"{user_provider}\"\n"),
    )
    .unwrap();

    let options =
        GreptimeOptions::<StandaloneOptions>::load_layered_options(config.path().to_str(), "")
            .unwrap();
    let fe_opts = options.component.frontend_options();

    let mut plugins = Plugins::new();
    plugins.insert(StandaloneFlag);
    plugins::setup_frontend_plugins_pre_build(&mut plugins, &[], &fe_opts, None)
        .await
        .unwrap();
    let user_provider = plugins.get::<UserProviderRef>();

    let (app, mut guard) = setup_test_http_app_with_frontend_and_user_provider(
        StorageType::File,
        "sql_api_user_provider_config",
        user_provider,
    )
    .await;
    let client = TestClient::new(app).await;

    let res = client
        .get("/v1/sql?db=public&sql=show tables;")
        .send()
        .await;
    let status = res.status();
    let body = res.text().await;
    assert_eq!(
        status,
        StatusCode::UNAUTHORIZED,
        "unexpected response body: {body}"
    );

    let res = client
        .get("/v1/sql?db=public&sql=show tables;")
        .header("Authorization", basic_auth("greptime_user", "greptime_pwd"))
        .send()
        .await;
    assert_eq!(res.status(), StatusCode::OK);

    guard.remove_all().await;
}

pub async fn test_metasrv_admin_http_auth_from_config() {
    use servers::http::{ExtraHttpRouterProvider, ExtraHttpRouterProviders};
    use servers::server::Server;

    struct PluginRoutes;
    impl ExtraHttpRouterProvider for PluginRoutes {
        fn router(&self) -> axum::Router {
            axum::Router::new().nest(
                "/admin",
                axum::Router::new()
                    .route("/plugin", axum::routing::get(|| async { StatusCode::OK })),
            )
        }
    }
    common_telemetry::init_default_ut_logging();

    for configured in [false, true] {
        let config = tempfile::NamedTempFile::new().unwrap();
        let contents = if configured {
            r#"user_provider = "static_user_provider:cmd:default=secret,reader:ro=secret,writer:rw=secret,ingest:wo=secret""#
        } else {
            ""
        };
        std::fs::write(config.path(), contents).unwrap();
        let mut options =
            GreptimeOptions::<MetasrvOptions>::load_layered_options(config.path().to_str(), "")
                .unwrap();
        options.component.http.addr = "127.0.0.1:0".into();
        options.component.grpc.bind_addr = "127.0.0.1:0".into();
        options.component.enable_telemetry = false;
        let mut plugins = Plugins::new();
        plugins::setup_metasrv_plugins_pre_build(
            &mut plugins,
            &options.plugins,
            &options.component,
        )
        .await
        .unwrap();
        let builder = MetasrvBuilder::new()
            .options(options.component)
            .kv_backend(Arc::new(MemoryKvBackend::new()));
        plugins::setup_metasrv_plugins_post_build(&mut plugins, &options.plugins, &builder)
            .await
            .unwrap();
        let metasrv = builder.plugins(plugins).build().await.unwrap();
        let manager = metasrv.runtime_switch_manager().clone();
        let mut instance = MetasrvInstance::new(metasrv).await.unwrap();
        let mut providers = ExtraHttpRouterProviders::new();
        providers.add(Arc::new(PluginRoutes));
        instance.plugins().insert(providers);
        instance.start().await.unwrap();
        let server = instance.http_server().unwrap();
        let client = TestClient::from_addr(server.bind_addr().unwrap());

        for (credentials, authenticated_status) in [
            (None, StatusCode::UNAUTHORIZED),
            (Some(("writer", "wrong")), StatusCode::UNAUTHORIZED),
            (Some(("reader", "secret")), StatusCode::FORBIDDEN),
            (Some(("default", "secret")), StatusCode::OK),
            (Some(("writer", "secret")), StatusCode::OK),
            (Some(("ingest", "secret")), StatusCode::OK),
        ] {
            let expected = if configured {
                authenticated_status
            } else {
                StatusCode::OK
            };
            manager.unset_maintenance_mode().await.unwrap();
            let mut request = client.post("/admin/maintenance/enable");
            if let Some((username, password)) = credentials {
                request = request.header("Authorization", basic_auth(username, password));
            }
            let response = request.send().await;
            assert_eq!(
                response.status(),
                expected,
                "configured={configured}, credentials={credentials:?}"
            );
            let enabled = expected == StatusCode::OK;
            assert_eq!(manager.maintenance_mode().await.unwrap(), enabled);
            if enabled {
                assert_eq!(response.json::<Value>().await, json!({"enabled": true}));
            }

            for path in ["/admin/health", "/admin/plugin"] {
                let mut request = client.get(path);
                if let Some((username, password)) = credentials {
                    request = request.header("Authorization", basic_auth(username, password));
                }
                assert_eq!(request.send().await.status(), expected);
            }
        }
        assert_eq!(
            client
                .get("/debug/workload_scheduler")
                .header("Authorization", basic_auth("reader", "secret"))
                .send()
                .await
                .status(),
            StatusCode::OK
        );
        assert_eq!(
            client.get("/admin/unknown").send().await.status(),
            StatusCode::NOT_FOUND
        );
        instance.shutdown().await.unwrap();
    }
}

#[tokio::test]
pub async fn test_cors() {
    let (app, mut guard) = setup_test_http_app_with_frontend(StorageType::File, "test_cors").await;
    let client = TestClient::new(app).await;

    let res = client.get("/health").send().await;

    assert_eq!(res.status(), StatusCode::OK);
    assert_eq!(
        res.headers()
            .get(http::header::ACCESS_CONTROL_ALLOW_ORIGIN)
            .expect("expect cors header origin"),
        "*"
    );

    let res = client
        .options("/health")
        .header("Access-Control-Request-Headers", "x-greptime-auth")
        .header("Access-Control-Request-Method", "DELETE")
        .header("Origin", "https://example.com")
        .send()
        .await;
    assert_eq!(res.status(), StatusCode::OK);
    assert_eq!(
        res.headers()
            .get(http::header::ACCESS_CONTROL_ALLOW_ORIGIN)
            .expect("expect cors header origin"),
        "*"
    );
    assert_eq!(
        res.headers()
            .get(http::header::ACCESS_CONTROL_ALLOW_HEADERS)
            .expect("expect cors header headers"),
        "*"
    );
    assert_eq!(
        res.headers()
            .get(http::header::ACCESS_CONTROL_ALLOW_METHODS)
            .expect("expect cors header methods"),
        "GET,POST,PUT,DELETE,HEAD"
    );

    guard.remove_all().await;
}

#[apply(both_deployment_cases)]
async fn test_sql_skip_wal(distributed: bool) {
    let mut cases = vec![HttpWalCase::new(
        "SQL",
        "/v1/sql",
        "application/x-www-form-urlencoded",
        "sql=INSERT+INTO+wal_sql+VALUES+(1%2C-1)%2C(2%2C1)",
    )];
    let mut sql_get = HttpWalCase::new(
        "SQL GET",
        "/v1/sql?sql=INSERT%20INTO%20wal_sql%20VALUES%20(1%2C-1)%2C(2%2C1)",
        "application/x-www-form-urlencoded",
        Vec::new(),
    );
    sql_get.get = true;
    cases.push(sql_get);
    for case in &mut cases {
        case.create_table = Some(if distributed {
            "CREATE TABLE IF NOT EXISTS wal_sql (ts TIMESTAMP TIME INDEX, v INT, PRIMARY KEY (v)) PARTITION ON COLUMNS (v) (v < 0, v >= 0)"
        } else {
            "CREATE TABLE IF NOT EXISTS wal_sql (ts TIMESTAMP TIME INDEX, v INT)"
        });
        case.expected_written_nodes = distributed.then_some(2);
    }
    check_http_skip_wal("sql", &cases, distributed).await;
}

fn logical_ddl(name: &str) -> String {
    format!(
        "CREATE TABLE IF NOT EXISTS {name} (ts TIMESTAMP TIME INDEX, host STRING PRIMARY KEY, val DOUBLE) ENGINE=metric WITH (on_physical_table='phy.dot')"
    )
}

#[tokio::test(flavor = "multi_thread")]
async fn logical_ddl_http_standalone() {
    check_logical_ddl_http(false).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn logical_ddl_http_distributed() {
    check_logical_ddl_http(true).await;
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "manual logical DDL throughput measurement"]
async fn logical_ddl_http_benchmark() {
    common_telemetry::init_default_ut_logging();
    let count: usize = std::env::var("GT_LOGICAL_DDL_BENCH_TABLES")
        .unwrap_or_else(|_| "1000".to_string())
        .parse()
        .unwrap();
    for (name, endpoint, batch_size) in [
        ("single", "/v1/sql", 1),
        ("multi_sql", "/v1/sql", 128),
        ("batch", "/v1/ddl/logical-tables", 128),
    ] {
        let mut instance =
            MockInstanceImpl::Standalone(
                tests_integration::standalone::GreptimeDbStandaloneBuilder::new(&format!(
                    "logical_ddl_bench_{name}"
                ))
                .with_event_recorder_options(
                    tests_integration::test_util::test_event_recorder_options(),
                )
                .build()
                .await,
            );
        let server = HttpServerBuilder::new(HttpOptions::default())
            .with_sql_handler(instance.frontend())
            .build();
        let client = TestClient::new(server.build(server.make_app()).unwrap()).await;
        let response = execute_sql(&client, "CREATE TABLE \"phy.dot\" (ts TIMESTAMP TIME INDEX, host STRING PRIMARY KEY, val DOUBLE) ENGINE=metric WITH (physical_metric_table='')").await;
        assert!(response.status().is_success(), "{}", response.text().await);
        let statements = (0..count)
            .map(|i| logical_ddl(&format!("bench_{i}")))
            .collect::<Vec<_>>();
        let start = std::time::Instant::now();
        for chunk in statements.chunks(batch_size) {
            let response = client
                .post(endpoint)
                .form(&[("sql", chunk.join(";"))])
                .send()
                .await;
            assert!(response.status().is_success(), "{}", response.text().await);
            assert_eq!(
                response.json::<Value>().await["output"]
                    .as_array()
                    .unwrap()
                    .len(),
                chunk.len()
            );
        }
        let elapsed = start.elapsed();
        let requests = count.div_ceil(batch_size);
        let procedures = if name == "batch" { requests } else { count };
        wait_for_event_data(&client,
            "SELECT count(DISTINCT procedure_id), count(DISTINCT table_name) FROM greptime_private.events WHERE type='create_logical_tables' AND json_get_string(procedure_trigger, 'type')='Submitted' AND table_name LIKE 'bench_%'",
            &format!("[[{procedures},{count}]]")).await;
        common_telemetry::info!(
            "Logical DDL: mode={name}, tables={count}, concurrency=1, HTTP requests={requests}, procedures={procedures}, elapsed={elapsed:?}"
        );
        instance.shutdown().await;
    }
}

async fn check_logical_ddl_http(distributed: bool) {
    common_telemetry::init_default_ut_logging();
    let events = tests_integration::test_util::test_event_recorder_options();
    let mut instance = if distributed {
        MockInstanceImpl::Distributed(
            tests_integration::cluster::GreptimeDbClusterBuilder::new("batch_logical_ddl")
                .await
                .with_event_recorder_options(events)
                .with_datanodes(3)
                .build(true)
                .await,
        )
    } else {
        MockInstanceImpl::Standalone(
            tests_integration::standalone::GreptimeDbStandaloneBuilder::new("batch_logical_ddl")
                .with_event_recorder_options(events)
                .build()
                .await,
        )
    };
    let frontend = instance.frontend();
    let server = HttpServerBuilder::new(HttpOptions::default())
        .with_sql_handler(frontend.clone())
        .build();
    let client = TestClient::new(server.build(server.make_app()).unwrap()).await;
    assert_eq!(
        client
            .get("/v1/capabilities")
            .send()
            .await
            .json::<Value>()
            .await["metric_batch_ddl"],
        1
    );
    let response = execute_sql(&client, "CREATE TABLE \"phy.dot\" (ts TIMESTAMP TIME INDEX, host STRING PRIMARY KEY, val DOUBLE) ENGINE=metric WITH (physical_metric_table='')").await;
    assert!(response.status().is_success(), "{}", response.text().await);

    for sql in [
        String::new(),
        format!("{}; SELECT 1", logical_ddl("rejected")),
        format!("{}; CREATE VIEW v AS SELECT 1", logical_ddl("rejected")),
        format!(
            "{}; CREATE TABLE copy LIKE batch_0",
            logical_ddl("rejected")
        ),
        format!("{}; CREATE TABLE copy AS SELECT 1", logical_ddl("rejected")),
        logical_ddl("rejected").replace("WITH (", "WITH (physical_metric_table='', "),
        format!(
            "{}; CREATE TABLE ordinary (ts TIMESTAMP TIME INDEX)",
            logical_ddl("rejected")
        ),
        format!(
            "{};{}",
            logical_ddl("rejected"),
            logical_ddl("public.rejected")
        ),
        format!("{};{}", logical_ddl("rejected"), logical_ddl("other.t")),
        format!(
            "{};{}",
            logical_ddl("rejected"),
            logical_ddl("other_physical").replace("phy.dot", "other")
        ),
        (0..129)
            .map(|i| logical_ddl(&format!("rejected_{i}")))
            .collect::<Vec<_>>()
            .join(";"),
    ] {
        let response = client
            .post("/v1/ddl/logical-tables")
            .form(&[("sql", sql)])
            .send()
            .await;
        assert!(!response.status().is_success(), "{}", response.text().await);
    }
    validate_data(
        "batch_rejected",
        &client,
        "SELECT count(*) FROM information_schema.tables WHERE table_name LIKE 'rejected%'",
        "[[0]]",
    )
    .await;

    let sql = (0..128)
        .map(|i| logical_ddl(&format!("batch_{i}")))
        .collect::<Vec<_>>()
        .join(";");
    let response = client
        .post("/v1/ddl/logical-tables")
        .form(&[("sql", sql)])
        .send()
        .await;
    assert!(response.status().is_success(), "{}", response.text().await);
    assert_eq!(
        response.json::<Value>().await["output"],
        json!(vec![json!({"affectedrows": 0}); 128])
    );
    wait_for_event_data(&client,
        "SELECT count(DISTINCT procedure_id), count(DISTINCT table_name) FROM greptime_private.events WHERE type='create_logical_tables' AND json_get_string(procedure_trigger, 'type')='Submitted' AND table_name LIKE 'batch_%'",
        "[[1,128]]").await;

    let physical_id = frontend
        .catalog_manager()
        .table("greptime", "public", "phy.dot", None)
        .await
        .unwrap()
        .unwrap()
        .table_info()
        .table_id();
    let mut ids = std::collections::HashSet::new();
    for i in 0..128 {
        let table = frontend
            .catalog_manager()
            .table("greptime", "public", &format!("batch_{i}"), None)
            .await
            .unwrap()
            .unwrap();
        let id = table.table_info().table_id();
        assert!(ids.insert(id));
        assert_ne!(id, physical_id);
        let bound_physical_id = frontend
            .table_metadata_manager()
            .table_route_manager()
            .get_physical_table_id(id)
            .await
            .unwrap();
        assert_eq!(bound_physical_id, physical_id);
        assert_eq!(
            table
                .table_info()
                .meta
                .options
                .extra_options
                .get("on_physical_table")
                .map(String::as_str),
            Some("phy.dot")
        );
        assert_eq!(table.schema().column_schemas().len(), 3);
    }
    let sql = logical_ddl("one_at_byte_limit");
    let padded = format!("{sql}{}", " ".repeat(1024 * 1024 - sql.len()));
    let response = client
        .post("/v1/ddl/logical-tables")
        .form(&[("sql", padded)])
        .send()
        .await;
    assert!(response.status().is_success(), "{}", response.text().await);

    let response = execute_sql(&client, "CREATE DATABASE inherited WITH ('skip_wal'='true', ttl='1h', 'compaction.type'='twcs'); CREATE TABLE inherited.phy (ts TIMESTAMP TIME INDEX, host STRING PRIMARY KEY, val DOUBLE) ENGINE=metric WITH (physical_metric_table='')").await;
    assert!(response.status().is_success(), "{}", response.text().await);
    let inherited = logical_ddl("inherited.ordinary").replace("phy.dot", "phy");
    let response = execute_sql(&client, &inherited).await;
    assert!(response.status().is_success(), "{}", response.text().await);
    let sql = format!(
        "{};{}",
        logical_ddl("batched").replace("phy.dot", "phy"),
        logical_ddl("explicit")
            .replace("phy.dot", "phy")
            .replace("WITH (", "WITH (skip_wal='false', ")
    );
    let response = client
        .post("/v1/ddl/logical-tables")
        .form(&[("sql", sql.as_str()), ("db", "greptime-inherited")])
        .send()
        .await;
    assert!(response.status().is_success(), "{}", response.text().await);
    let catalog = frontend.catalog_manager();
    let ordinary = catalog
        .table("greptime", "inherited", "ordinary", None)
        .await
        .unwrap()
        .unwrap();
    let batched = catalog
        .table("greptime", "inherited", "batched", None)
        .await
        .unwrap()
        .unwrap();
    let explicit = catalog
        .table("greptime", "inherited", "explicit", None)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        ordinary.table_info().meta.options,
        batched.table_info().meta.options
    );
    assert!(batched.table_info().meta.options.skip_wal);
    assert!(!explicit.table_info().meta.options.skip_wal);
    assert!(
        !batched
            .table_info()
            .meta
            .options
            .extra_options
            .contains_key("compaction.type")
    );

    let response = execute_sql(&client, "CREATE TABLE partitioned (ts TIMESTAMP TIME INDEX, host STRING PRIMARY KEY, val DOUBLE) PARTITION ON COLUMNS (host) (host < 'm', host >= 'm') ENGINE=metric WITH (physical_metric_table='')").await;
    assert!(response.status().is_success(), "{}", response.text().await);
    let partitioned = logical_ddl("bad_partition")
        .replace("phy.dot", "partitioned")
        .replace(
            "ENGINE=",
            "PARTITION ON COLUMNS (host) (host < 'n', host >= 'n') ENGINE=",
        );
    let response = execute_sql(&client, &partitioned).await;
    assert!(!response.status().is_success());
    let sql = format!(
        "{};{partitioned}",
        logical_ddl("before_bad_partition").replace("phy.dot", "partitioned")
    );
    let response = client
        .post("/v1/ddl/logical-tables")
        .form(&[("sql", sql)])
        .send()
        .await;
    assert!(!response.status().is_success());
    assert!(
        catalog
            .table("greptime", "public", "before_bad_partition", None)
            .await
            .unwrap()
            .is_none()
    );

    let matching = partitioned
        .replace("bad_partition", "matching_partition")
        .replace("'n'", "'m'");
    let response = execute_sql(&client, &matching).await;
    assert!(response.status().is_success(), "{}", response.text().await);
    let sql = format!(
        "{};{}",
        matching.replace("matching_partition", "batch_matching_partition"),
        logical_ddl("batch_inherited_partition").replace("phy.dot", "partitioned")
    );
    let response = client
        .post("/v1/ddl/logical-tables")
        .form(&[("sql", sql)])
        .send()
        .await;
    assert!(response.status().is_success(), "{}", response.text().await);

    let original_id = frontend
        .catalog_manager()
        .table("greptime", "public", "batch_0", None)
        .await
        .unwrap()
        .unwrap()
        .table_info()
        .table_id();
    let sql = format!("{};{}", logical_ddl("batch_0"), logical_ddl("batch_new"));
    for _ in 0..2 {
        let response = client
            .post("/v1/ddl/logical-tables")
            .form(&[("sql", &sql)])
            .send()
            .await;
        assert!(response.status().is_success(), "{}", response.text().await);
    }
    let old = frontend
        .catalog_manager()
        .table("greptime", "public", "batch_0", None)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(original_id, old.table_info().table_id());
    let response = execute_sql(
        &client,
        "INSERT INTO batch_0 (ts, host, val) VALUES (1, 'a', 2.0); INSERT INTO batch_new (ts, host, val) VALUES (2, 'b', 3.0)",
    )
    .await;
    assert!(response.status().is_success(), "{}", response.text().await);
    validate_data(
        "batch_values",
        &client,
        "SELECT val FROM batch_0 UNION ALL SELECT val FROM batch_new ORDER BY val",
        "[[2.0],[3.0]]",
    )
    .await;
    let ctx = session::context::QueryContext::arc();
    let provider =
        auth::static_user_provider_from_option("static_user_provider:cmd:readonly:ro=password")
            .unwrap();
    let user = auth::UserProvider::authenticate(
        &provider,
        auth::Identity::UserId("readonly", None),
        auth::Password::PlainText("password".to_string().into()),
    )
    .await
    .unwrap();
    ctx.set_current_user(user);
    frontend
        .plugins()
        .get_or_insert::<auth::PermissionCheckerRef, _>(auth::DefaultPermissionChecker::arc);
    let result = servers::query_handler::sql::SqlQueryHandler::create_logical_tables(
        frontend.as_ref(),
        &logical_ddl("read_only_denied"),
        ctx,
    )
    .await;
    assert!(result.is_err());
    assert!(
        frontend
            .catalog_manager()
            .table("greptime", "public", "read_only_denied", None)
            .await
            .unwrap()
            .is_none()
    );

    struct FailAfterExecution(&'static str);
    impl servers::interceptor::SqlQueryInterceptor for FailAfterExecution {
        type Error = frontend::error::Error;
        fn post_execute(
            &self,
            _: common_query::Output,
            _: QueryContextRef,
        ) -> frontend::error::Result<common_query::Output> {
            use common_query::Output;
            match self.0 {
                "rows" => Ok(Output::new_with_affected_rows(1)),
                "records" => Ok(Output::new_with_record_batches(
                    common_recordbatch::RecordBatches::empty(),
                )),
                "stream" => Ok(Output::new_with_stream(Box::pin(
                    common_recordbatch::RecordBatchStreamWrapper::new(
                        Arc::new(datatypes::schema::Schema::new(vec![])),
                        futures::stream::iter([Err::<common_recordbatch::RecordBatch, _>(
                            common_recordbatch::error::CreateRecordBatchesSnafu {
                                reason: "sensitive-option-value",
                            }
                            .build(),
                        )]),
                    ),
                ))),
                _ => frontend::error::InvalidSqlSnafu {
                    err_msg: "sensitive-option-value",
                }
                .fail(),
            }
        }
    }
    frontend
        .plugins()
        .insert::<servers::interceptor::SqlQueryInterceptorRef<frontend::error::Error>>(Arc::new(
            FailAfterExecution("error"),
        ));
    for mode in ["error", "rows", "records", "stream"] {
        frontend
            .plugins()
            .map_mut::<servers::interceptor::SqlQueryInterceptorRef<frontend::error::Error>, _, _>(
                |plugin| *plugin.unwrap() = Arc::new(FailAfterExecution(mode)),
            );
        let name = format!("created_before_error_{mode}");
        let response = client
            .post("/v1/ddl/logical-tables")
            .form(&[("sql", logical_ddl(&name))])
            .send()
            .await;
        assert!(!response.status().is_success(), "{mode}");
        assert!(!format!("{:?}", response.headers()).contains("sensitive-option-value"));
        let body = response.json::<Value>().await;
        assert!(body.get("output").is_none());
        assert_eq!(body["error"], "logical-table batch failed");
        assert!(
            frontend
                .catalog_manager()
                .table("greptime", "public", &name, None)
                .await
                .unwrap()
                .is_some()
        );
    }
    instance.shutdown().await;
}

pub async fn test_sql_api(store_type: StorageType) {
    let (app, mut guard) = setup_test_http_app_with_frontend(store_type, "sql_api").await;
    let client = TestClient::new(app).await;
    let res = client.get("/v1/sql").send().await;
    assert_eq!(res.status(), StatusCode::BAD_REQUEST);

    let body = serde_json::from_str::<ErrorResponse>(&res.text().await).unwrap();
    assert_eq!(body.code(), 1004);
    assert_eq!(body.error(), "sql parameter is required.");

    let res = client
        .get("/v1/sql?sql=select * from numbers limit 10")
        .send()
        .await;
    assert_eq!(res.status(), StatusCode::OK);

    let body = serde_json::from_str::<GreptimedbV1Response>(&res.text().await).unwrap();
    let output = body.output();
    assert_eq!(output.len(), 1);
    assert_eq!(
        output[0],
        serde_json::from_value::<GreptimeQueryOutput>(json!({
            "records" :{"schema":{"column_schemas":[{"name":"number","data_type":"UInt32"}]},"rows":[[0],[1],[2],[3],[4],[5],[6],[7],[8],[9]],"total_rows":10}
        })).unwrap()
    );

    // test influxdb_v1 result format
    let res = client
        .get("/v1/sql?format=influxdb_v1&sql=select * from numbers limit 10")
        .send()
        .await;
    assert_eq!(res.status(), StatusCode::OK);

    let body = serde_json::from_str::<InfluxdbV1Response>(&res.text().await).unwrap();
    let output = body.results();
    assert_eq!(output.len(), 1);
    assert_eq!(
        output[0],
        serde_json::from_value::<InfluxdbOutput>(json!({
            "statement_id":0,"series":[{"name":"","columns":["number"],"values":[[0],[1],[2],[3],[4],[5],[6],[7],[8],[9]]}]
        })).unwrap()
    );

    // test json result format
    let res = client
        .get("/v1/sql?format=json&sql=select * from numbers limit 10")
        .send()
        .await;
    assert_eq!(res.status(), StatusCode::OK);

    let body = res.json::<Value>().await;
    let data = body.get("data").expect("Missing 'data' field in response");

    let expected = json!([
        {"number": 0}, {"number": 1}, {"number": 2}, {"number": 3}, {"number": 4},
        {"number": 5}, {"number": 6}, {"number": 7}, {"number": 8}, {"number": 9}
    ]);
    assert_eq!(data, &expected);

    // test insert and select
    let res = client
        .get("/v1/sql?sql=insert into demo values('host, \"name', 66.6, 1024, 0)")
        .send()
        .await;
    assert_eq!(res.status(), StatusCode::OK);

    // select *
    let res = client
        .get("/v1/sql?sql=select * from demo limit 10")
        .send()
        .await;
    assert_eq!(res.status(), StatusCode::OK);

    let body = serde_json::from_str::<GreptimedbV1Response>(&res.text().await).unwrap();
    let output = body.output();
    assert_eq!(output.len(), 1);

    assert_eq!(
        output[0],
        serde_json::from_value::<GreptimeQueryOutput>(json!({
            "records":{"schema":{"column_schemas":[{"name":"host","data_type":"String"},{"name":"cpu","data_type":"Float64"},{"name":"memory","data_type":"Float64"},{"name":"ts","data_type":"TimestampMillisecond"}]},"rows":[["host, \"name",66.6,1024.0,0]],"total_rows":1}
        })).unwrap()
    );

    // select with projections
    let res = client
        .get("/v1/sql?sql=select cpu, ts from demo limit 10")
        .send()
        .await;
    assert_eq!(res.status(), StatusCode::OK);

    let body = serde_json::from_str::<GreptimedbV1Response>(&res.text().await).unwrap();
    let output = body.output();
    assert_eq!(output.len(), 1);

    assert_eq!(
        output[0],
        serde_json::from_value::<GreptimeQueryOutput>(json!({
            "records":{"schema":{"column_schemas":[{"name":"cpu","data_type":"Float64"},{"name":"ts","data_type":"TimestampMillisecond"}]},"rows":[[66.6,0]],"total_rows":1}
        })).unwrap()
    );

    // select with column alias
    let res = client
        .get("/v1/sql?sql=select cpu as c, ts as time from demo limit 10")
        .send()
        .await;
    assert_eq!(res.status(), StatusCode::OK);

    let body = serde_json::from_str::<GreptimedbV1Response>(&res.text().await).unwrap();
    let output = body.output();
    assert_eq!(output.len(), 1);
    assert_eq!(
        output[0],
        serde_json::from_value::<GreptimeQueryOutput>(json!({
            "records":{"schema":{"column_schemas":[{"name":"c","data_type":"Float64"},{"name":"time","data_type":"TimestampMillisecond"}]},"rows":[[66.6,0]],"total_rows":1}
        })).unwrap()
    );

    // test multi-statement
    let res = client
        .get("/v1/sql?sql=select cpu, ts from demo limit 1;select cpu, ts from demo where ts > 0;")
        .send()
        .await;
    assert_eq!(res.status(), StatusCode::OK);

    let body = serde_json::from_str::<GreptimedbV1Response>(&res.text().await).unwrap();
    let outputs = body.output();
    assert_eq!(outputs.len(), 2);
    assert_eq!(
        outputs[0],
        serde_json::from_value::<GreptimeQueryOutput>(json!({
            "records":{"schema":{"column_schemas":[{"name":"cpu","data_type":"Float64"},{"name":"ts","data_type":"TimestampMillisecond"}]},"rows":[[66.6,0]],"total_rows":1}
        })).unwrap()
    );
    assert_eq!(
        outputs[1],
        serde_json::from_value::<GreptimeQueryOutput>(json!({
            "records":{"rows":[], "schema":{"column_schemas":[{"name":"cpu","data_type":"Float64"},{"name":"ts","data_type":"TimestampMillisecond"}]}, "total_rows":0}
        }))
        .unwrap()
    );

    // test multi-statement with error
    let res = client
        .get("/v1/sql?sql=select cpu, ts from demo limit 1;select cpu, ts from demo2 where ts > 0;")
        .send()
        .await;
    assert_eq!(res.status(), StatusCode::BAD_REQUEST);

    let body = serde_json::from_str::<ErrorResponse>(&res.text().await).unwrap();
    assert!(body.error().contains("Table not found"));
    assert_eq!(body.code(), ErrorCode::TableNotFound as u32);

    // test database given
    let res = client
        .get("/v1/sql?db=public&sql=select cpu, ts from demo limit 1")
        .send()
        .await;
    assert_eq!(res.status(), StatusCode::OK);

    let body = serde_json::from_str::<GreptimedbV1Response>(&res.text().await).unwrap();
    let outputs = body.output();
    assert_eq!(outputs.len(), 1);
    assert_eq!(
        outputs[0],
        serde_json::from_value::<GreptimeQueryOutput>(json!({
            "records":{"schema":{"column_schemas":[{"name":"cpu","data_type":"Float64"},{"name":"ts","data_type":"TimestampMillisecond"}]},"rows":[[66.6,0]],"total_rows":1}
        })).unwrap()
    );

    // test database not found
    let res = client
        .get("/v1/sql?db=notfound&sql=select cpu, ts from demo limit 1")
        .send()
        .await;
    assert_eq!(res.status(), StatusCode::BAD_REQUEST);
    let body = serde_json::from_str::<ErrorResponse>(&res.text().await).unwrap();
    assert_eq!(body.code(), ErrorCode::DatabaseNotFound as u32);

    // test catalog-schema given
    let res = client
        .get("/v1/sql?db=greptime-public&sql=select cpu, ts from demo limit 1")
        .send()
        .await;
    assert_eq!(res.status(), StatusCode::OK);

    let body = serde_json::from_str::<GreptimedbV1Response>(&res.text().await).unwrap();
    let outputs = body.output();
    assert_eq!(outputs.len(), 1);
    assert_eq!(
        outputs[0],
        serde_json::from_value::<GreptimeQueryOutput>(json!({
            "records":{"schema":{"column_schemas":[{"name":"cpu","data_type":"Float64"},{"name":"ts","data_type":"TimestampMillisecond"}]},"rows":[[66.6,0]],"total_rows":1}
        })).unwrap()
    );

    // test invalid catalog
    let res = client
        .get("/v1/sql?db=notfound2-schema&sql=select cpu, ts from demo limit 1")
        .send()
        .await;
    assert_eq!(res.status(), StatusCode::BAD_REQUEST);
    let body = serde_json::from_str::<ErrorResponse>(&res.text().await).unwrap();
    assert_eq!(body.code(), ErrorCode::DatabaseNotFound as u32);

    // test invalid schema
    let res = client
        .get("/v1/sql?db=greptime-schema&sql=select cpu, ts from demo limit 1")
        .send()
        .await;
    assert_eq!(res.status(), StatusCode::BAD_REQUEST);
    let body = serde_json::from_str::<ErrorResponse>(&res.text().await).unwrap();
    assert_eq!(body.code(), ErrorCode::DatabaseNotFound as u32);

    // test analyze format
    let res = client
        .get("/v1/sql?sql=explain analyze format json select cpu, ts from demo limit 1")
        .send()
        .await;
    assert_eq!(res.status(), StatusCode::OK);
    let body = serde_json::from_str::<GreptimedbV1Response>(&res.text().await).unwrap();
    let output = body.output();
    assert_eq!(output.len(), 1);
    // this is something only json format can show
    assert!(format!("{:?}", output[0]).contains("\\\"param\\\""));

    // test csv format
    let res = client
        .get("/v1/sql?format=csv&sql=select cpu,ts,host from demo limit 1")
        .send()
        .await;
    assert_eq!(res.status(), StatusCode::OK);
    let body = &res.text().await;
    // Must be escaped correctly: 66.6,0,"host, ""name"
    assert_eq!(body, "66.6,0,\"host, \"\"name\"\r\n");

    // csv with names
    let res = client
        .get("/v1/sql?format=csvWithNames&sql=select cpu,ts,host from demo limit 1")
        .send()
        .await;
    assert_eq!(res.status(), StatusCode::OK);
    let body = &res.text().await;
    assert_eq!(body, "cpu,ts,host\r\n66.6,0,\"host, \"\"name\"\r\n");

    // csv with names and types
    let res = client
        .get("/v1/sql?format=csvWithNamesAndTypes&sql=select cpu,ts,host from demo limit 1")
        .send()
        .await;
    assert_eq!(res.status(), StatusCode::OK);
    let body = &res.text().await;
    assert_eq!(
        body,
        "cpu,ts,host\r\nFloat64,TimestampMillisecond,String\r\n66.6,0,\"host, \"\"name\"\r\n"
    );
    // test null format
    let res = client
        .get("/v1/sql?format=null&sql=select cpu,ts,host from demo limit 1")
        .send()
        .await;
    assert_eq!(res.status(), StatusCode::OK);
    let body = &res.text().await;
    assert!(body.contains("1 rows in set."));
    assert!(body.ends_with("sec.\n"));

    // test parse method
    let res = client.get("/v1/sql/parse?sql=desc table t").send().await;
    assert_eq!(res.status(), StatusCode::OK);
    assert_eq!(
        res.text().await,
        r#"[{"DescribeTable":{"name":[{"Identifier":{"value":"t","quote_style":null,"span":{"start":{"line":0,"column":0},"end":{"line":0,"column":0}}}}]}}]"#,
    );

    // test timezone header
    let res = client
        .get("/v1/sql?&sql=show variables system_time_zone")
        .header(
            TryInto::<HeaderName>::try_into(GREPTIME_TIMEZONE_HEADER_NAME.to_string()).unwrap(),
            "Asia/Shanghai",
        )
        .send()
        .await
        .text()
        .await;
    assert!(res.contains("SYSTEM_TIME_ZONE") && res.contains("UTC"));
    let res = client
        .get("/v1/sql?&sql=show variables time_zone")
        .header(
            TryInto::<HeaderName>::try_into(GREPTIME_TIMEZONE_HEADER_NAME.to_string()).unwrap(),
            "Asia/Shanghai",
        )
        .send()
        .await
        .text()
        .await;
    assert!(res.contains("TIME_ZONE") && res.contains("Asia/Shanghai"));
    let res = client
        .get("/v1/sql?&sql=show variables system_time_zone")
        .send()
        .await
        .text()
        .await;
    assert!(res.contains("SYSTEM_TIME_ZONE") && res.contains("UTC"));
    let res = client
        .get("/v1/sql?&sql=show variables time_zone")
        .send()
        .await
        .text()
        .await;
    assert!(res.contains("TIME_ZONE") && res.contains("UTC"));
    guard.remove_all().await;
}

#[tokio::test]
async fn test_sql_format_api() {
    let (app, mut guard) =
        setup_test_http_app_with_frontend(StorageType::File, "sql_format_api").await;
    let client = TestClient::new(app).await;

    // missing sql
    let res = client.get("/v1/sql/format").send().await;
    assert_eq!(res.status(), StatusCode::BAD_REQUEST);

    let body = serde_json::from_str::<ErrorResponse>(&res.text().await).unwrap();
    assert_eq!(body.code(), 1004);
    assert_eq!(body.error(), "sql parameter is required.");

    // with sql
    let res = client
        .get("/v1/sql/format?sql=select%201%20as%20x")
        .send()
        .await;
    assert_eq!(res.status(), StatusCode::OK);

    let json: serde_json::Value = serde_json::from_str(&res.text().await).unwrap();
    let formatted = json
        .get("formatted")
        .and_then(|v| v.as_str())
        .unwrap_or_default();
    assert_eq!(formatted, "SELECT 1 AS x;");

    // complex query
    let complex_query = "WITH RECURSIVE slow_cte AS (SELECT 1 AS n, md5(CAST(random() AS STRING)) AS hash UNION ALL SELECT n + 1, md5(concat(hash, n)) FROM slow_cte WHERE n < 4500) SELECT COUNT(*) FROM slow_cte";
    let encoded_complex_query = encode(complex_query);

    let query_params = format!("/v1/sql/format?sql={encoded_complex_query}");
    let res = client.get(&query_params).send().await;
    assert_eq!(res.status(), StatusCode::OK);

    let json: serde_json::Value = serde_json::from_str(&res.text().await).unwrap();
    let formatted = json
        .get("formatted")
        .and_then(|v| v.as_str())
        .unwrap_or_default();
    assert_eq!(
        formatted,
        "WITH RECURSIVE slow_cte AS (SELECT 1 AS n, md5(CAST(random() AS STRING)) AS hash UNION ALL SELECT n + 1, md5(concat(hash, n)) FROM slow_cte WHERE n < 4500) SELECT COUNT(*) FROM slow_cte;"
    );

    guard.remove_all().await;
}

pub async fn test_http_analyze_stream_scan_diagnostics(store_type: StorageType) {
    // Check both levels of JSON: the analyze node schema and the verbose scan
    // object inside its string-valued `param`.
    fn scan_details(node: &Value, scans: &mut Vec<Value>) {
        assert!(node["name"].is_string());
        assert!(node["param"].is_string());
        assert!(node["output_rows"].is_u64());
        assert!(node["elapsed_compute"].is_u64());
        assert!(node["metrics"].is_object());
        if matches!(
            node["name"].as_str(),
            Some("SeqScan" | "UnorderedScan" | "SeriesScan")
        ) {
            let (_, fields) = node["param"].as_str().unwrap().split_once("), ").unwrap();
            let fields = if fields.starts_with('{') {
                fields.to_string()
            } else {
                format!("{{{fields}}}")
            };
            let details: Value = serde_json::from_str(&fields).unwrap();
            assert_eq!(details["projection"], json!(["reading", "ts"]));
            assert!(
                details["filters"]
                    .as_array()
                    .is_some_and(|filters| !filters.is_empty())
            );
            assert_eq!(details["time_range"], "TimestampRange{[0ms,6000ms)}");
            assert_eq!(details["file_summary"]["files"], 2);
            assert_eq!(details["file_summary"]["rows"], 4);
            assert_eq!(details["file_summary"]["row_groups"], 2);
            assert_eq!(details["max_part_range"]["files"], 2);
            assert!(details["max_part_range"].get("identifier").is_none());
            scans.push(details);
        }
        for child in node["children"].as_array().unwrap() {
            scan_details(child, scans);
        }
    }
    fn assert_verbose(scans: &[Value]) {
        assert!(!scans.is_empty());
        for scan in scans {
            let files = scan["files"].as_array().unwrap();
            assert_eq!(files.len(), 2);
            for key in ["rows", "size", "index_size"] {
                assert_eq!(
                    scan["file_summary"][key],
                    files
                        .iter()
                        .map(|file| file[key].as_u64().unwrap())
                        .sum::<u64>()
                );
            }
        }
    }

    let (app, mut guard) = setup_test_http_app_with_frontend(store_type, "scan_diagnostics").await;
    let client = TestClient::new(app).await;
    for sql in [
        "CREATE TABLE scan_diagnostics (host STRING PRIMARY KEY, reading DOUBLE, ts TIMESTAMP TIME INDEX)",
        "INSERT INTO scan_diagnostics VALUES ('a', 1, 0), ('b', 2, 3000)",
        "ADMIN FLUSH_TABLE('scan_diagnostics')",
        "INSERT INTO scan_diagnostics VALUES ('c', 3, 2000), ('d', 4, 5000)",
        "ADMIN FLUSH_TABLE('scan_diagnostics')",
        "INSERT INTO scan_diagnostics VALUES ('outside', 5, 10000)",
        "ADMIN FLUSH_TABLE('scan_diagnostics')",
        "INSERT INTO scan_diagnostics VALUES ('mem', 6, 1000)",
    ] {
        let response = execute_sql(&client, sql).await;
        let status = response.status();
        let body = response.text().await;
        assert_eq!(status, StatusCode::OK, "{sql}: {body}");
        let body: Value = serde_json::from_str(&body).unwrap();
        assert!(body.get("error").is_none(), "{body}");
    }
    let query = "SELECT reading, ts FROM scan_diagnostics WHERE ts >= 0 AND ts < 6000";
    let sql = format!("EXPLAIN ANALYZE FORMAT JSON {query}");
    let response = execute_sql(&client, &sql).await;
    let status = response.status();
    let body = response.text().await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let body: Value = serde_json::from_str(&body).unwrap();
    let mut explain_scans = vec![];
    for row in body["output"][0]["records"]["rows"].as_array().unwrap() {
        if row[0].is_null() {
            assert_eq!(row[2], "Total rows: 5");
            continue;
        }
        let plan: Value = serde_json::from_str(row[2].as_str().unwrap()).unwrap();
        scan_details(&plan, &mut explain_scans);
    }
    assert!(!explain_scans.is_empty());
    assert!(explain_scans.iter().all(|scan| scan.get("files").is_none()));

    let sql = format!("EXPLAIN ANALYZE VERBOSE FORMAT JSON {query}");
    let response = client
        .post("/v1/sql/analyze/stream?snapshot_interval_ms=100")
        .header("Accept", "text/event-stream")
        .form(&BTreeMap::from([("sql", sql)]))
        .send()
        .await;
    assert_eq!(response.status(), StatusCode::OK);
    let body = response.text().await;
    let mut first_scan_seen = false;
    let mut final_seen = false;
    for event in body.split("\n\n") {
        let Some(data) = event.lines().find_map(|line| line.strip_prefix("data: ")) else {
            continue;
        };
        let payload: Value = serde_json::from_str(data).unwrap();
        let mut scans = vec![];
        for stage in payload["metrics"].as_array().unwrap() {
            assert!(stage["stage"].is_u64());
            assert!(stage["node"].is_u64());
            scan_details(&stage["plan"], &mut scans);
        }
        // Every available scan is checked, including its first appearance. A fast
        // query may finish before the first periodic snapshot.
        first_scan_seen |= !scans.is_empty();
        if payload["state"] == "final" {
            assert_verbose(&scans);
            final_seen = true;
        }
    }
    assert!(first_scan_seen && final_seen, "{body}");
    guard.remove_all().await;
}

pub async fn test_http_analyze_stream_tql(store_type: StorageType) {
    common_telemetry::init_default_ut_logging();
    let (app, mut guard) =
        setup_test_prom_app_with_frontend(store_type, "analyze_stream_tql").await;
    let client = TestClient::new(app).await;

    let res = client
        .post("/v1/sql/analyze/stream")
        .header("Accept", "text/event-stream")
        .form(&BTreeMap::from([(
            "sql".to_string(),
            "TQL ANALYZE VERBOSE (0, 10, '5s') demo".to_string(),
        )]))
        .send()
        .await;
    assert_eq!(res.status(), StatusCode::OK);
    assert!(
        res.headers()
            .get("content-type")
            .and_then(|value| value.to_str().ok())
            .is_some_and(|value| value.starts_with("text/event-stream"))
    );
    let body = res.text().await;
    let final_event = body
        .split("\n\n")
        .find(|event| event.lines().any(|line| line == "event: final"))
        .expect(&body);
    let payload = final_event
        .lines()
        .find_map(|line| line.strip_prefix("data: "))
        .map(|data| serde_json::from_str::<Value>(data).unwrap())
        .unwrap();
    assert_eq!(payload["state"], "final");
    assert!(payload["metrics"].as_array().is_some_and(|v| !v.is_empty()));
    assert!(
        payload["output"]["records"]["rows"]
            .as_array()
            .is_some_and(|v| !v.is_empty())
    );

    let res = client
        .post("/v1/sql/analyze/stream")
        .header("Accept", "text/event-stream")
        .form(&BTreeMap::from([(
            "sql".to_string(),
            "TQL ANALYZE VERBOSE FORMAT JSON (0, 10, '5s') demo".to_string(),
        )]))
        .send()
        .await;
    assert_eq!(res.status(), StatusCode::OK);
    assert!(res.text().await.contains("event: final"));

    guard.remove_all().await;
}

pub async fn test_http_sql_slow_query(store_type: StorageType) {
    let (app, mut guard) = setup_test_http_app_with_frontend_and_slow_query_threshold(
        store_type,
        "sql_api",
        Duration::from_millis(100),
    )
    .await;
    let client = TestClient::new(app).await;

    let slow_query = "SELECT count(*) FROM generate_series(1, 50000000)";
    let encoded_slow_query = encode(slow_query);

    let query_params = format!("/v1/sql?sql={encoded_slow_query}");
    let res = client.get(&query_params).send().await;
    assert_eq!(res.status(), StatusCode::OK);

    let table = format!("{}.{}", DEFAULT_PRIVATE_SCHEMA_NAME, SLOW_QUERY_TABLE_NAME);
    let query = format!(
        "SELECT {} FROM {table} WHERE {} = '{slow_query}'",
        SLOW_QUERY_TABLE_QUERY_COLUMN_NAME, SLOW_QUERY_TABLE_QUERY_COLUMN_NAME
    );

    let expected = format!(r#"[["{}"]]"#, slow_query);
    wait_for_data(&client, &query, &expected).await;

    guard.remove_all().await;
}

pub async fn test_prometheus_promql_api(store_type: StorageType) {
    let (app, mut guard) = setup_test_http_app_with_frontend(store_type, "promql_api").await;
    let client = TestClient::new(app).await;

    let res = client
        .get("/v1/promql?query=abs(demo{host=\"Hangzhou\"})&start=0&end=100&step=5s")
        .send()
        .await;
    assert_eq!(res.status(), StatusCode::OK);

    let json_text = res.text().await;
    assert!(serde_json::from_str::<GreptimedbV1Response>(&json_text).is_ok());

    let res = client
        .get("/v1/promql?query=1&start=0&end=100&step=5s&format=csv")
        .send()
        .await;
    assert_eq!(res.status(), StatusCode::OK);

    let csv_body = &res.text().await;
    assert_eq!(
        "0,1.0\r\n5000,1.0\r\n10000,1.0\r\n15000,1.0\r\n20000,1.0\r\n25000,1.0\r\n30000,1.0\r\n35000,1.0\r\n40000,1.0\r\n45000,1.0\r\n50000,1.0\r\n55000,1.0\r\n60000,1.0\r\n65000,1.0\r\n70000,1.0\r\n75000,1.0\r\n80000,1.0\r\n85000,1.0\r\n90000,1.0\r\n95000,1.0\r\n100000,1.0\r\n",
        csv_body
    );

    guard.remove_all().await;
}

/// Keeps the plan of the last PromQL request so a test can prove which route answered it.
///
/// The plan is only complete once the response body has been drained: a frontend plan keeps its
/// region stages behind `MergeScanExec`, whose `children()` is empty, and those stages fill in their
/// metrics while the body streams out. `take_plan` therefore runs after the body is consumed and
/// leaves nothing behind, so no request can read the plan of another one.
#[derive(Default)]
struct PromRouteObserver {
    last_plan: Mutex<Option<Arc<dyn ExecutionPlan>>>,
    promql_executions: Mutex<usize>,
}

impl PromQueryInterceptor for PromRouteObserver {
    type Error = servers::error::Error;

    fn post_execute(
        &self,
        output: common_query::Output,
        _query_ctx: QueryContextRef,
    ) -> servers::error::Result<common_query::Output> {
        *self.last_plan.lock().unwrap() = output.meta.plan.clone();
        *self.promql_executions.lock().unwrap() += 1;
        Ok(output)
    }
}

impl PromRouteObserver {
    /// Takes the plan of the request that just finished.
    fn take_plan(&self) -> Arc<dyn ExecutionPlan> {
        self.last_plan
            .lock()
            .unwrap()
            .take()
            .expect("the request finished without the observer seeing the plan it executed")
    }

    /// Counts and clears the PromQL executions since the previous call, and
    /// discards any unconsumed plan from a request before that boundary.
    fn take_promql_executions(&self) -> usize {
        self.last_plan.lock().unwrap().take();
        let mut executions = self.promql_executions.lock().unwrap();
        let count = *executions;
        *executions = 0;
        count
    }
}

/// Every plan node of every stage of an executed plan, in plan order.
fn plan_nodes(plan: &Arc<dyn ExecutionPlan>) -> Vec<Value> {
    fn push(node: &Value, nodes: &mut Vec<Value>) {
        nodes.push(node.clone());
        if let Some(children) = node["children"].as_array() {
            for child in children {
                push(child, nodes);
            }
        }
    }

    let stages = query::analyze_plan_metrics_to_json_value(plan, true)
        .expect("an executed plan's metrics serialize to JSON");
    let mut nodes = Vec::new();
    for stage in stages
        .as_array()
        .expect("plan metrics are a list of stages")
    {
        push(&stage["plan"], &mut nodes);
    }
    nodes
}

/// The nodes of `plan` named `name`.
fn plan_nodes_named(plan: &Arc<dyn ExecutionPlan>, name: &str) -> Vec<Value> {
    plan_nodes(plan)
        .into_iter()
        .filter(|node| node["name"] == name)
        .collect()
}

/// Whether the executed plan answered on the native fused-series route.
///
/// Every stage is searched: on a vector query the fused node runs inside the region stage behind
/// `MergeScanExec`, while on a constant it is the frontend plan itself.
fn executes_fused_series(plan: &Arc<dyn ExecutionPlan>) -> bool {
    !plan_nodes_named(plan, "FusedSeriesExec").is_empty()
}

/// One row of a PromQL result: its tag columns in schema order, its timestamp and its value.
type PromqlRow = (Vec<(String, String)>, i64, f64);

/// Checks that a native result plans one fused node, that a constant plans no scan and a vector one
/// scan exposing `scan_partitions` partitions, and returns the plan's view of the fused node.
///
/// `exec` is the fused node that really ran. For a vector it is the frontend node, whose tree the
/// JSON view flattens into children, so it is passed in rather than read from `plan`.
fn assert_native_plan(
    plan: &Arc<dyn ExecutionPlan>,
    exec: &Arc<dyn ExecutionPlan>,
    scan_partitions: Option<usize>,
    context: &str,
) -> Value {
    let fused = {
        let mut nodes = plan_nodes_named(plan, "FusedSeriesExec");
        // One node, or the pair a collected metadata drop is: the producer that runs the tree on
        // each partition and the consumer that converts the assembled frames into rows. These
        // fixture tables declare their tag column nullable, so the drop is collected and the pair is
        // what a vector statement plans.
        assert!(
            (1..=2).contains(&nodes.len()),
            "{context}: expected one fused node or the boundary's pair: {nodes:?}"
        );
        nodes.remove(0)
    };
    // The tree the node ran, as its own line renders it: `native_tree=[...]`. The JSON view reports
    // each node of that tree as its own child, next to the plans the operator reads, so this is the
    // one place the tree is still a single text.
    let display = datafusion::physical_plan::displayable(exec.as_ref())
        .indent(false)
        .to_string();
    let tree = display
        .split_once("native_tree=[")
        .map(|(_, tree)| tree.to_string())
        .unwrap_or_else(|| panic!("{context}: the fused node renders no tree: {display}"));
    let scans = plan_nodes_named(plan, "SeriesScanExec");
    let Some(partitions) = scan_partitions else {
        // A constant reads no frame: its one value per grid point comes from the tree alone, so the
        // node has no child, plans no scan and binds no source.
        assert!(
            scans.is_empty(),
            "{context}: a constant planned a scan: {scans:?}"
        );
        assert!(
            exec.children().is_empty(),
            "{context}: a constant's fused node reads a child: {fused}"
        );
        assert!(
            !tree.contains("Input"),
            "{context}: a constant's tree binds an input: {tree}"
        );
        return fused;
    };
    assert_eq!(
        scans.len(),
        1,
        "{context}: a vector must read exactly one scan: {scans:?}"
    );
    // A fused node can read its region through a router and a merge scan, whose region half is
    // dispatched rather than nested, so the scan it reads is the one this statement observed.
    let scan = scans[0].clone();
    assert_eq!(
        scan["name"], "SeriesScanExec",
        "{context}: the statement's scan is not a series scan: {scan}"
    );
    let scan_description = scan["param"].as_str().unwrap_or_default();
    assert!(
        scan_description.contains(&format!("partitions={partitions}")),
        "{context}: the scan does not expose {partitions} partitions: {scan_description}"
    );
    // Both inputs of one selector name the one source, so a tree that reads two sources or none
    // would have had to pair or gather them.
    assert_eq!(
        tree.matches("source=0").count(),
        1,
        "{context}: the tree does not read the one source: {tree}"
    );
    assert!(
        !tree.contains("source=1"),
        "{context}: the tree reads a second source: {tree}"
    );
    // What the node did is in its own set: the registrations name the partition they ran on, and the
    // samples and values are the counts the tree recorded. Which partition did that work is the
    // canonical router's hash over the series it was delivered, so these are "some partition"
    // claims; the figure the statement fixes - how many values the partitions published between them
    // - is asserted against the result by [`assert_native_partition_output`].
    let metrics = node_metric_set(exec);
    let published = metrics
        .iter()
        .filter(|metric| metric.value().name() == "native.root.output_values")
        .map(|metric| metric.value().as_usize())
        .sum::<usize>();
    assert!(
        published > 0,
        "no partition of `{context}` published a value: {display}"
    );
    let read = metrics
        .iter()
        .filter(|metric| metric.value().name() == "native.root.input_samples")
        .map(|metric| metric.value().as_usize())
        .sum::<usize>();
    assert!(
        read > 0,
        "no partition of `{context}` read any input sample: {display}"
    );
    fused
}

/// Checks that the fused node that actually ran answered the whole result with the expected
/// fused and child partition widths, and that the values its partitions published add up to the
/// rows the result holds.
///
/// The JSON drops `metric.partition()`, so the per-partition figures are only on the captured node.
/// Which partition produced which value is the execution's routing over the series it was
/// delivered, so the total is the assertion; the split is reported in the failure messages, never
/// asserted.
fn assert_native_partition_output(
    fused: &Arc<dyn ExecutionPlan>,
    partitions: usize,
    child_partitions: Option<usize>,
    expected_rows: usize,
    context: &str,
) {
    let output_partitions = fused.output_partitioning().partition_count();
    assert_eq!(
        output_partitions, partitions,
        "{context}: the fused node runs {output_partitions} partitions, not {partitions}"
    );
    let children = fused.children();
    if let Some(expected_child) = child_partitions {
        assert_eq!(
            children.len(),
            1,
            "{context}: the fused node reads {} children, not one",
            children.len()
        );
        let child_width = children[0].output_partitioning().partition_count();
        assert_eq!(
            child_width, expected_child,
            "{context}: the fused node's one child runs {child_width} partitions, not \
             {expected_child}"
        );
    } else {
        assert!(
            children.is_empty(),
            "{context}: the fused node reads {} children, not none",
            children.len()
        );
    }
    let metrics = node_metric_set(fused);
    let mut values_by_partition = vec![0_usize; partitions];
    for metric in metrics.iter() {
        if metric.value().name() != "native.root.output_values" {
            continue;
        }
        let MetricValue::Count { count, .. } = metric.value() else {
            continue;
        };
        let partition = metric.partition().unwrap_or_else(|| {
            panic!("{context}: the fused node reports output values for no partition")
        });
        let values = values_by_partition.get_mut(partition).unwrap_or_else(|| {
            panic!("{context}: partition {partition} of the fused node is not one of {partitions}")
        });
        *values += count.value();
    }
    // A partition-local tree publishes on the owners the canonical router hashed each series onto,
    // so which partition folds what - and how many partitions fold anything at all - is the router's
    // hash of the series it was delivered, not a property of the statement: a small fixture can leave
    // some owners empty, which is not evidence of lost work. The total below is the assertion that
    // every value was produced.
    assert!(
        values_by_partition.iter().any(|values| *values > 0),
        "{context}: no native execution partition reported values: {values_by_partition:?}"
    );
    assert_eq!(
        values_by_partition.iter().sum::<usize>(),
        expected_rows,
        "{context}: the partitions reported a different number of values than the result holds"
    );
}

/// The registrations the fused node's tree made, exactly as they were recorded.
///
/// [`datafusion::physical_plan::ExecutionPlan::metrics`] leaves them out: a flat set cannot say
/// which tree node recorded what, so the node keeps its own set for readers that key by name.
fn node_metric_set(
    plan: &Arc<dyn datafusion::physical_plan::ExecutionPlan>,
) -> datafusion::physical_plan::metrics::MetricsSet {
    plan.downcast_ref::<promql::extension_plan::FusedSeriesExec>()
        .unwrap_or_else(|| panic!("the plan is a FusedSeriesExec, not {}", plan.name()))
        .node_metric_set()
}

/// The columns of a result as (name, type, nullable).
fn result_columns(schema: &SchemaRef) -> Vec<(String, DataType, bool)> {
    schema
        .fields()
        .iter()
        .map(|field| {
            (
                field.name().clone(),
                field.data_type().clone(),
                field.is_nullable(),
            )
        })
        .collect()
}

/// Checks the schema the native route reports: the time index, then one nullable `Float64` per
/// series field, then one nullable `Utf8` per tag.
///
/// A constant reports no tags and no series fields: its one value per grid point is `value` on the
/// `time` grid.
///
/// The tags are stated by the caller rather than read off the result: a vector that matches no
/// series reports no row to read them from, and still answers with its tag columns.
fn assert_native_result_schema(schema: &SchemaRef, tags: &[&str], value_name: &str, context: &str) {
    // The time index and the one field the tree reports, then one `Utf8` column per tag. The
    // native route names the value column after the expression, so the caller states that name;
    // `value`/`val` are the legacy route's names.
    let mut columns = vec![
        (
            if tags.is_empty() { "time" } else { "ts" }.to_string(),
            DataType::Timestamp(TimeUnit::Millisecond, None),
            false,
        ),
        (value_name.to_string(), DataType::Float64, true),
    ];
    for name in tags {
        columns.push(((*name).to_string(), DataType::Utf8, true));
    }
    // A rows layout declares the per-row name column after the labels; a constant has no rows and
    // no labels, and stays the two columns it always was.
    if !tags.is_empty() {
        columns.push(("__name__".to_string(), DataType::Utf8, true));
    }
    assert_eq!(
        result_columns(schema),
        columns,
        "{context}: native result schema"
    );
}

/// Checks the schema the legacy route reports by role rather than by position or field name, which
/// it does not share with the native route: one millisecond time column, one `Float64` value column
/// whose name contains the field it derives from, and one `Utf8` column per tag, named exactly as
/// that tag.
///
/// The value column's name is checked loosely because a computed legacy vector column may be named
/// after the expression that computes it; only constants are compared field for field.
///
/// As on the native route the tags are stated by the caller, so a vector that matches no series is
/// still expected to answer with its tag columns.
fn assert_legacy_result_schema(schema: &SchemaRef, tags: &[&str], context: &str) {
    let time_column = if tags.is_empty() { "time" } else { "ts" };
    let columns = result_columns(schema);
    assert_eq!(
        columns.len(),
        2 + tags.len(),
        "{context}: legacy result columns: {columns:?}"
    );
    let times = columns
        .iter()
        .filter(|column| matches!(column.1, DataType::Timestamp(TimeUnit::Millisecond, None)))
        .collect::<Vec<_>>();
    assert_eq!(
        times.len(),
        1,
        "{context}: legacy result reports one millisecond time column: {columns:?}"
    );
    assert_eq!(
        times[0].0, time_column,
        "{context}: legacy time column name: {columns:?}"
    );
    let values = columns
        .iter()
        .filter(|column| column.1 == DataType::Float64)
        .collect::<Vec<_>>();
    assert_eq!(
        values.len(),
        1,
        "{context}: legacy result reports one Float64 value column: {columns:?}"
    );
    assert!(
        values[0].0.contains("val"),
        "{context}: legacy value column does not name the field it derives from: {columns:?}"
    );
    let tag_names = columns
        .iter()
        .filter(|column| column.1 == DataType::Utf8)
        .map(|column| column.0.as_str())
        .collect::<Vec<_>>();
    assert_eq!(
        tag_names, tags,
        "{context}: legacy tag columns: {columns:?}"
    );
}

/// Compares two complete row lists: the same series at the same timestamps, and values that agree to
/// a relative `1e-9`. Comparing the keys row by row is what rejects a prefix, a duplicate or a
/// missing series; a row count alone would accept the first two.
fn assert_rows_eq(actual: &[PromqlRow], expected: &[PromqlRow], context: &str) {
    let keys = |rows: &[PromqlRow]| {
        rows.iter()
            .map(|(tags, timestamp, _)| (tags.clone(), *timestamp))
            .collect::<Vec<_>>()
    };
    assert_eq!(
        keys(actual),
        keys(expected),
        "{context}: the result does not name the expected series and times"
    );
    for (actual, expected) in actual.iter().zip(expected) {
        let tolerance = 1e-9 * expected.2.abs().max(1.0);
        assert!(
            (actual.2 - expected.2).abs() <= tolerance,
            "{context}: series {:?} at {} must report {}, found {}",
            expected.0,
            expected.1,
            expected.2,
            actual.2
        );
    }
}

/// The three grid points of every fixture host: its two stored samples, then the last of them carried
/// forward to the last point. `value` turns a stored sample into the queried value.
fn fixture_rows(value: impl Fn(f64) -> f64) -> Vec<PromqlRow> {
    (0..8)
        .flat_map(|host| {
            let tags = vec![("host".to_string(), format!("h{host}"))];
            [
                (0, value((host + 1) as f64)),
                (1_000, value((host + 2) as f64)),
                (2_000, value((host + 2) as f64)),
            ]
            .into_iter()
            .map(move |(timestamp, value)| (tags.clone(), timestamp, value))
        })
        .collect()
}

/// Replays the captured raw scan through both public FusedSeries output formats.
async fn assert_raw_scan_fused_formats(observer: &NativeFusedObserver, frontend: &Arc<Instance>) {
    let table_id = frontend
        .catalog_manager()
        .table("greptime", "public", "native_demo", None)
        .await
        .unwrap()
        .expect("fixture table exists")
        .table_info()
        .table_id();
    let (_, route) = frontend
        .table_metadata_manager()
        .table_route_manager()
        .get_physical_table_route(table_id)
        .await
        .unwrap();
    assert_eq!(
        route.region_routes.len(),
        1,
        "fixture has exactly one physical region"
    );

    observer.clear();
    let (_, row_schema, _) = promql_output(frontend, "native_demo", Some(true), "0", "2").await;
    let origin = observer.take_statement("native_demo");
    let children = origin.children();
    assert_eq!(children.len(), 1, "the fused origin has exactly one child");
    // The fused node reads the statement's dispatched raw read through its one child, so the raw
    // scan is the one the region planned: it is observed on its own rather than nested here.
    let scan_plan = observer.take_scan("native_demo");
    let scan = scan_plan
        .downcast_ref::<table::table::scan::SeriesScanExec>()
        .expect("the observed raw input is a real SeriesScanExec");
    let raw_schema = Arc::clone(scan.series_schema());
    let label_source = scan.label_source().clone();
    let ordering = scan.raw_series_ordering();
    let grid = Arc::new(EvalGrid::try_new(GridSpec::try_new(0, 1_000, 3).unwrap()).unwrap());
    let output_schema = Arc::new(SeriesSchema {
        fields: Arc::clone(&raw_schema.fields),
        eval_grid: Some(Arc::clone(&grid)),
    });
    let raw_type = promql::native::plan::NativeType::Samples(Arc::clone(&raw_schema));
    let root = promql::native::plan::NativeNode {
        expr: promql::native::plan::NativeExpr::Instant {
            input: Box::new(promql::native::plan::NativeNode {
                expr: promql::native::plan::NativeExpr::Input(promql::native::plan::BoundInput {
                    source_index: 0,
                    output: raw_type.clone(),
                    ordering,
                    time_unit: Default::default(),
                }),
                output: raw_type,
            }),
            op: promql::native::plan::BoundInstant {
                lookback_ms: 300_000,
                offset_ms: 0,
                at_ms: None,
                value: promql::native::plan::InstantValue::Sample,
                output_grid: Arc::clone(&grid),
            },
        },
        output: promql::native::plan::NativeType::Samples(Arc::clone(&output_schema)),
    };
    let tree = promql::native::plan::NativeTree::try_new(root).unwrap();
    let binding = promql::extension_plan::FusedSeriesBinding {
        grid,
        metric_name: Some(Arc::from("native_demo")),
        time_index: row_schema
            .fields()
            .iter()
            .find(|field| {
                matches!(
                    field.data_type(),
                    DataType::Timestamp(TimeUnit::Millisecond, _)
                )
            })
            .expect("PromQL result has a millisecond timestamp field")
            .name()
            .clone(),
        tags: vec!["host".to_string()],
    };
    let logical_child = LogicalPlan::EmptyRelation(EmptyRelation {
        produce_one_row: false,
        schema: DFSchema::try_from(scan.schema()).unwrap().into(),
    });
    let expected = fixture_rows(|value| value);
    for format in [
        promql::extension_plan::FusedOutputFormat::PlainRows,
        promql::extension_plan::FusedOutputFormat::SeriesFrame,
    ] {
        let scan_plan = scan_plan.clone().reset_state().unwrap();
        let exec = promql::extension_plan::FusedSeries::try_new_with_format(
            Arc::from("native_demo"),
            tree.clone(),
            binding.clone(),
            vec![logical_child.clone()],
            if format == promql::extension_plan::FusedOutputFormat::SeriesFrame {
                let packed = common_query::series_frame::pack_evaluated_series(
                    Box::pin(futures::stream::empty()),
                    Arc::clone(&output_schema),
                )
                .unwrap();
                Arc::new(DFSchema::try_from(packed.schema()).unwrap())
            } else {
                row_schema.clone().to_dfschema_ref().unwrap()
            },
            format,
        )
        .unwrap()
        .to_execution_plan(vec![(scan_plan.clone(), label_source.clone(), ordering)])
        .unwrap();
        let context = "standalone raw SeriesScanExec replay";
        let mut actual = Vec::new();
        let mut closed = 0;
        let mut partition_counts = Vec::new();
        for partition in 0..4 {
            let stream = exec
                .execute(
                    partition,
                    datafusion::prelude::SessionContext::new().task_ctx(),
                )
                .unwrap();
            if format == promql::extension_plan::FusedOutputFormat::SeriesFrame {
                let series = common_query::series_frame::unpack_evaluated_series(stream, None)
                    .unwrap()
                    .try_collect::<Vec<_>>()
                    .await
                    .unwrap();
                assert!(
                    !series.is_empty(),
                    "partition {partition} emitted no series frames"
                );
                partition_counts.push(
                    series
                        .iter()
                        .map(|(s, _)| s.time.timestamps().unwrap().len())
                        .sum::<usize>(),
                );
                for (series, last) in series {
                    assert_eq!(series.metric.name(), Some("native_demo"));
                    assert_eq!(series.metric.tags().len(), 1);
                    assert_eq!(series.fields.len(), 1);
                    let host = series.metric.get("host").unwrap().to_string();
                    let timestamps = series.time.timestamps().unwrap();
                    let samples = series.fields.get(0).unwrap();
                    for (i, timestamp) in timestamps.iter().enumerate() {
                        let SampleRef::Float(value) = samples.iter().nth(i).unwrap() else {
                            panic!("expected float sample")
                        };
                        actual.push((vec![("host".to_string(), host.clone())], *timestamp, value));
                    }
                    closed += usize::from(last);
                }
            } else {
                // The rows layout declares the per-row metric-name column after the labels, and this
                // replay binds `native_demo` as the metric the tree evaluates: every row reports it.
                assert_eq!(row_schema.fields().len(), 4);
                let name_field = row_schema
                    .fields()
                    .iter()
                    .rposition(|field| datatypes::schema::is_metric_name_field(field))
                    .expect("the rows layout declares the metric-name column");
                assert_eq!(
                    name_field,
                    row_schema.fields().len() - 1,
                    "the name column is appended after the labels: {name_field}"
                );
                let batches = stream.try_collect::<Vec<_>>().await.unwrap();
                let mut count = 0;
                for batch in batches {
                    let ts = batch
                        .column_by_name(&binding.time_index)
                        .unwrap()
                        .as_any()
                        .downcast_ref::<TimestampMillisecondArray>()
                        .unwrap();
                    let host = batch
                        .column_by_name("host")
                        .unwrap()
                        .as_any()
                        .downcast_ref::<StringArray>()
                        .unwrap();
                    // The native route names its value column after the expression, so the
                    // type is what identifies it; `val` is only the legacy route's name.
                    let values = batch
                        .columns()
                        .iter()
                        .find(|column| column.data_type() == &DataType::Float64)
                        .expect("one Float64 value column")
                        .as_any()
                        .downcast_ref::<Float64Array>()
                        .unwrap();
                    let names = batch
                        .column_by_name("__name__")
                        .expect("the rows carry the name column")
                        .as_any()
                        .downcast_ref::<StringArray>()
                        .unwrap();
                    assert_eq!(names.null_count(), 0, "every row reports its metric name");
                    for i in 0..batch.num_rows() {
                        assert_eq!(
                            "native_demo",
                            names.value(i),
                            "a row names the metric the bound tree evaluates"
                        );
                        actual.push((
                            vec![("host".to_string(), host.value(i).to_string())],
                            ts.value(i),
                            values.value(i),
                        ));
                        count += 1;
                    }
                }
                assert!(count > 0, "partition {partition} emitted no rows");
                partition_counts.push(count);
            }
        }
        assert_eq!(partition_counts.len(), 4);
        assert!(
            partition_counts.iter().all(|count| *count > 0),
            "all four partitions emitted output: {partition_counts:?}"
        );
        assert_eq!(partition_counts.iter().sum::<usize>(), 24);
        if format == promql::extension_plan::FusedOutputFormat::SeriesFrame {
            assert_eq!(closed, 8, "one closing frame per host series");
        }
        actual.sort_unstable_by(|left, right| left.0.cmp(&right.0).then(left.1.cmp(&right.1)));
        assert_rows_eq(&actual, &expected, context);
        assert_native_partition_output(&exec, 4, Some(4), 24, context);
    }
}

/// Runs one PromQL query through the public frontend handler and returns the plan it executed, the
/// schema it answered with and every row it reported.
async fn promql_output(
    frontend: &Arc<Instance>,
    query: &str,
    native: Option<bool>,
    start: &str,
    end: &str,
) -> (Arc<dyn ExecutionPlan>, SchemaRef, Vec<PromqlRow>) {
    let mut query_ctx = QueryContextBuilder::default();
    // `None` states nothing, so the session and the engine-wide default answer; `Some(false)` asks
    // for the existing route explicitly, which the engine default cannot say on its own.
    if let Some(native) = native {
        query_ctx = query_ctx.set_extension(
            "query.experimental_native_promql".to_string(),
            native.to_string(),
        );
    }
    let prom_query = PromQuery {
        query: query.to_string(),
        start: start.to_string(),
        end: end.to_string(),
        step: "1s".to_string(),
        ..Default::default()
    };
    let outputs = SqlQueryHandler::do_promql_query(
        frontend.as_ref(),
        &prom_query,
        Arc::new(query_ctx.build()),
    )
    .await;
    let output = outputs
        .into_iter()
        .next()
        .expect("a PromQL query answers once")
        .unwrap_or_else(|error| panic!("`{query}` failed: {error}"));
    let plan = output
        .meta
        .plan
        .clone()
        .expect("a query reports the plan it executed");
    let output_data = match output.data {
        common_query::OutputData::RecordBatches(batches) => batches,
        common_query::OutputData::Stream(stream) => {
            common_recordbatch::RecordBatches::try_collect(stream)
                .await
                .unwrap_or_else(|error| panic!("`{query}` result collection failed: {error}"))
        }
        common_query::OutputData::AffectedRows(rows) => {
            panic!("`{query}` returned affected rows: {rows}")
        }
    };
    // The collected batches keep the schema the stream reported, so a result that holds no row still
    // names the columns its route answers with.
    let schema = output_data.schema().arrow_schema().clone();
    let mut rows = Vec::new();
    for batch in output_data.iter() {
        let batch = batch.df_record_batch();
        let arrow_schema = batch.schema();
        let timestamps = batch
            .columns()
            .iter()
            .find_map(|column| column.as_any().downcast_ref::<TimestampMillisecondArray>())
            .unwrap_or_else(|| panic!("`{query}` reports no millisecond timestamp column"));
        let values = batch
            .columns()
            .iter()
            .find_map(|column| column.as_any().downcast_ref::<Float64Array>())
            .unwrap_or_else(|| panic!("`{query}` reports no Float64 value column"));
        // The tags are the result's string columns, in schema order: a column the schema names but
        // no row carries would be caught by the row comparison below.
        let tag_columns = arrow_schema
            .fields()
            .iter()
            .enumerate()
            .filter(|(_, field)| matches!(field.data_type(), DataType::Utf8 | DataType::Utf8View))
            .map(|(index, field)| {
                (
                    index,
                    field.name().clone(),
                    datatypes::schema::is_metric_name_field(field),
                )
            })
            .collect::<Vec<_>>();
        for row in 0..batch.num_rows() {
            assert!(
                timestamps.is_valid(row),
                "`{query}`: null timestamp at row {row}"
            );
            assert!(values.is_valid(row), "`{query}`: null value at row {row}");
            // The name column is declared on every rows layout and is null for a row whose value is
            // computed rather than read from a series; the labels themselves are never null.
            let tags = tag_columns
                .iter()
                .filter_map(|(index, name, is_name)| {
                    let column = batch.column(*index);
                    let value = match column.data_type() {
                        DataType::Utf8 => {
                            let array = column.as_any().downcast_ref::<StringArray>().unwrap();
                            if !array.is_valid(row) {
                                assert!(*is_name, "`{query}`: null tag {name} at row {row}");
                                return None;
                            }
                            array.value(row).to_string()
                        }
                        DataType::Utf8View => {
                            let array = column.as_any().downcast_ref::<StringViewArray>().unwrap();
                            if !array.is_valid(row) {
                                assert!(*is_name, "`{query}`: null tag {name} at row {row}");
                                return None;
                            }
                            array.value(row).to_string()
                        }
                        other => panic!("`{query}`: tag column {name} is not a string: {other}"),
                    };
                    Some((name.clone(), value))
                })
                .collect::<Vec<_>>();
            rows.push((tags, timestamps.value(row), values.value(row)));
        }
    }
    rows.sort_unstable_by(|left, right| left.0.cmp(&right.0).then(left.1.cmp(&right.1)));
    (plan, schema, rows)
}

/// Checks public PromQL results and the executed plan of every request on both routes.
///
/// One standalone frontend serves both routes: the engine-wide option is on, so each request's own
/// hint decides its route, and the test-local observer proves which one answered. Every response is
/// compared whole - result type, labels, timestamp and value - and never by prefix.
pub async fn test_prometheus_native_promql_route(store_type: StorageType) {
    let plugins = Plugins::default();
    let observer = Arc::new(PromRouteObserver::default());
    plugins.insert::<PromQueryInterceptorRef<servers::error::Error>>(observer.clone());
    let mut instance =
        native_promql_standalone("promql_native_route", store_type, 0, plugins).await;
    let client = prom_client(&instance).await;
    let native_hint = ("x-greptime-hints", "query.experimental_native_promql=true");

    for sql in [
        // One series to compute over, one whose only value is zero, and one table that keeps no row.
        "CREATE TABLE native_route (ts TIMESTAMP TIME INDEX, val DOUBLE, host STRING, PRIMARY KEY (host))",
        "CREATE TABLE native_zero (ts TIMESTAMP TIME INDEX, val DOUBLE, host STRING, PRIMARY KEY (host))",
        "CREATE TABLE native_empty (ts TIMESTAMP TIME INDEX, val DOUBLE, host STRING, PRIMARY KEY (host))",
        "CREATE TABLE native_int (ts TIMESTAMP TIME INDEX, val BIGINT, host STRING, PRIMARY KEY (host))",
        "INSERT INTO native_route(host, val, ts) VALUES ('h1', 1.0, 0), ('h1', 2.0, 1000)",
        "INSERT INTO native_int(host, val, ts) VALUES ('h1', 2, 1000), ('h2', 2, 1000)",
        "INSERT INTO native_zero(host, val, ts) VALUES ('z', 0.0, 0), ('z', 0.0, 1000)",
    ] {
        let res = client
            .get(&format!("/v1/sql?db=public&sql={}", encode(sql)))
            .send()
            .await;
        assert_eq!(res.status(), StatusCode::OK, "{sql}");
    }

    // One expression per shape a statement root can take: a folded constant, a negated constant, a
    // broadcast on either side of the input, a negation compiled as one, and two divisions by zero.
    // `100 / 0` is `+Inf` and `0 / 0` is `NaN`: both are reported as the values they are, not as a
    // missing sample, so each series keeps its row.
    let instants = [
        ("1 + 2", json!({"resultType":"scalar","result":[1.0,"3.0"]})),
        ("-1", json!({"resultType":"scalar","result":[1.0,"-1.0"]})),
        (
            "native_route * 100",
            json!({"resultType":"vector","result":[{"metric":{"host":"h1"},"value":[1.0,"200.0"]}]}),
        ),
        (
            "100 / native_route",
            json!({"resultType":"vector","result":[{"metric":{"host":"h1"},"value":[1.0,"50.0"]}]}),
        ),
        (
            "-native_route",
            json!({"resultType":"vector","result":[{"metric":{"host":"h1"},"value":[1.0,"-2.0"]}]}),
        ),
        (
            "100 / native_zero",
            json!({"resultType":"vector","result":[{"metric":{"host":"z"},"value":[1.0,"+Inf"]}]}),
        ),
        (
            "native_zero / 0",
            json!({"resultType":"vector","result":[{"metric":{"host":"z"},"value":[1.0,"NaN"]}]}),
        ),
        // A selector that matches nothing broadcasts over no series, and a table that holds no row
        // reports no series either; a constant answers on the grid it was asked about in both cases.
        (
            "native_route{host=\"absent\"} * 100",
            json!({"resultType":"vector","result":[]}),
        ),
        ("native_empty", json!({"resultType":"vector","result":[]})),
        // An integer field answers float samples, and `count_values` writes the value as Go's `'f'`
        // form does.
        (
            "native_int{host=\"h1\"}",
            json!({"resultType":"vector","result":[{"metric":{"__name__":"native_int","host":"h1"},"value":[1.0,"2.0"]}]}),
        ),
        (
            "count_values(\"v\", native_int)",
            json!({"resultType":"vector","result":[{"metric":{"v":"2"},"value":[1.0,"2.0"]}]}),
        ),
    ];
    for native in [false, true] {
        for (query, expected) in &instants {
            let mut request = client.get(&format!(
                "/v1/prometheus/api/v1/query?query={}&time=1",
                encode(query)
            ));
            // The engine-wide default is on here, so the request states the route it wants in both
            // directions: a missing value would leave the choice to the default, which is native.
            request = request.header(
                native_hint.0,
                if native {
                    "query.experimental_native_promql=true"
                } else {
                    "query.experimental_native_promql=false"
                },
            );
            let res = request.send().await;
            assert_eq!(res.status(), StatusCode::OK, "`{query}`, native={native}");
            let body = serde_json::from_str::<PrometheusJsonResponse>(&res.text().await).unwrap();
            assert_eq!(body.status, "success", "`{query}`, native={native}");
            let actual = serde_json::to_value(&body.data).unwrap();
            assert_eq!(&actual, expected, "`{query}`, native={native}");
            assert_eq!(
                executes_fused_series(&observer.take_plan()),
                native,
                "`{query}` asked native={native} but executed the other route"
            );
        }
    }

    // A subquery root is a matrix natively, while query_range rejects a range vector.
    let res = client
        .get("/v1/prometheus/api/v1/query?query=native_route[5m:1m]&time=300")
        .header(native_hint.0, native_hint.1)
        .send()
        .await;
    assert_eq!(res.status(), StatusCode::OK);
    let body = serde_json::from_str::<PrometheusJsonResponse>(&res.text().await).unwrap();
    assert_eq!(
        serde_json::to_value(&body.data).unwrap()["resultType"],
        "matrix"
    );
    assert_eq!(
        serde_json::to_value(&body.data).unwrap()["result"][0]["values"],
        json!([
            [60.0, "2.0"],
            [120.0, "2.0"],
            [180.0, "2.0"],
            [240.0, "2.0"],
            [300.0, "2.0"]
        ])
    );
    let res = client
        .get(
            "/v1/prometheus/api/v1/query_range?query=native_route[5m:1m]&start=300&end=300&step=1s",
        )
        .header(native_hint.0, native_hint.1)
        .send()
        .await;
    assert_eq!(res.status(), StatusCode::BAD_REQUEST);
    assert!(res.text().await.contains("range vector"));

    // A range selector root answers the window's samples at their own timestamps, and both routes
    // encode the same matrix.
    let mut answers = Vec::new();
    for native in [false, true] {
        let res = client
            .get("/v1/prometheus/api/v1/query?query=native_route[5m]&time=1")
            .header(
                native_hint.0,
                if native {
                    "query.experimental_native_promql=true"
                } else {
                    "query.experimental_native_promql=false"
                },
            )
            .send()
            .await;
        assert_eq!(res.status(), StatusCode::OK, "native={native}");
        let body = serde_json::from_str::<PrometheusJsonResponse>(&res.text().await).unwrap();
        assert_eq!(
            executes_fused_series(&observer.take_plan()),
            native,
            "native={native}"
        );
        answers.push(serde_json::to_value(&body.data).unwrap());
    }
    assert_eq!(answers[0], answers[1]);
    assert_eq!(answers[1]["resultType"], "matrix");
    assert_eq!(
        answers[1]["result"][0]["values"],
        json!([[0.0, "1.0"], [1.0, "2.0"]])
    );

    // The same expression over a range: a matrix carries every grid point of every series, with the
    // last sample carried forward, and both routes answer it with the same one.
    let query = encode("native_route * 100");
    let expected = json!({"resultType":"matrix","result":[{"metric":{"host":"h1"},"values":[[0.0,"100.0"],[1.0,"200.0"],[2.0,"200.0"]]}]});
    for native in [false, true] {
        let mut request = client.get(&format!(
            "/v1/prometheus/api/v1/query_range?query={query}&start=0&end=2&step=1s"
        ));
        // Both routes are asked for explicitly: the engine default is on, so leaving the value out
        // would ask for neither.
        request = request.header(
            native_hint.0,
            if native {
                "query.experimental_native_promql=true"
            } else {
                "query.experimental_native_promql=false"
            },
        );
        let res = request.send().await;
        assert_eq!(res.status(), StatusCode::OK, "range query, native={native}");
        let body = serde_json::from_str::<PrometheusJsonResponse>(&res.text().await).unwrap();
        assert_eq!(body.status, "success", "range query, native={native}");
        let actual = serde_json::to_value(&body.data).unwrap();
        assert_eq!(&actual, &expected, "range query, native={native}");
        assert_eq!(
            executes_fused_series(&observer.take_plan()),
            native,
            "the hinted range query executed the other route"
        );
    }

    instance.guard.remove_all().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn test_promql_aggregate_parameter_authorization() {
    common_telemetry::init_default_ut_logging();

    struct ParameterPermission;

    impl auth::PermissionChecker for ParameterPermission {
        fn check_permission(
            &self,
            _: auth::UserInfoRef,
            _: auth::PermissionReq,
        ) -> auth::error::Result<auth::PermissionResp> {
            Ok(auth::PermissionResp::Allow)
        }

        fn check_permission_with_table_targets(
            &self,
            _: auth::UserInfoRef,
            req: auth::PermissionReq,
            targets: auth::PermissionTableTargets,
            _: Option<&str>,
        ) -> auth::error::Result<auth::PermissionResp> {
            let checked = match req {
                auth::PermissionReq::Action(action) => action == auth::PROMQL_QUERY,
                auth::PermissionReq::SqlStatement(statement) => {
                    matches!(statement, sql::statements::statement::Statement::Tql(_))
                }
                _ => false,
            };
            if !checked {
                return Ok(auth::PermissionResp::Allow);
            }
            let denied = match targets {
                // Denying an unresolved target cannot show that `auth_limit_deny` was checked.
                auth::PermissionTableTargets::Unresolved => false,
                auth::PermissionTableTargets::Resolved(targets) => targets.iter().any(|target| {
                    target.catalog == "greptime"
                        && target.schema == "public"
                        && target.table == "auth_limit_deny"
                }),
            };
            Ok(if denied {
                auth::PermissionResp::Reject
            } else {
                auth::PermissionResp::Allow
            })
        }
    }

    let observer = Arc::new(PromRouteObserver::default());
    let checker: auth::PermissionCheckerRef = Arc::new(ParameterPermission);
    let plugins = Plugins::default();
    plugins.insert::<auth::PermissionCheckerRef>(checker);
    plugins.insert::<PromQueryInterceptorRef<servers::error::Error>>(observer.clone());
    let mut instance = native_promql_standalone(
        "promql_aggregate_parameter_authorization",
        StorageType::File,
        0,
        plugins,
    )
    .await;
    let client = prom_client(&instance).await;

    for sql in [
        "CREATE TABLE auth_param_phy (ts TIMESTAMP TIME INDEX, val DOUBLE) ENGINE=metric WITH ('physical_metric_table' = 'true')",
        "CREATE TABLE auth_limit_ok (host STRING, ts TIMESTAMP TIME INDEX, val DOUBLE, PRIMARY KEY (host)) ENGINE=metric WITH ('on_physical_table' = 'auth_param_phy')",
        "CREATE TABLE auth_limit_deny (host STRING, ts TIMESTAMP TIME INDEX, val DOUBLE, PRIMARY KEY (host)) ENGINE=metric WITH ('on_physical_table' = 'auth_param_phy')",
        "CREATE TABLE auth_value (host STRING, ts TIMESTAMP TIME INDEX, val DOUBLE, PRIMARY KEY (host)) ENGINE=metric WITH ('on_physical_table' = 'auth_param_phy')",
        "INSERT INTO auth_limit_ok (host, ts, val) VALUES ('limit', 0, 1), ('limit', 1000, 1)",
        "INSERT INTO auth_limit_deny (host, ts, val) VALUES ('limit', 0, 1), ('limit', 1000, 1)",
        "INSERT INTO auth_value (host, ts, val) VALUES ('a', 0, 3), ('a', 1000, 3), ('b', 0, 7), ('b', 1000, 7)",
    ] {
        let res = client
            .get(&format!("/v1/sql?db=public&sql={}", encode(sql)))
            .send()
            .await;
        assert_eq!(res.status(), StatusCode::OK, "{sql}");
    }

    async fn prom_request(client: &TestClient, endpoint: &str, query: &str) -> TestResponse {
        let bounds = match endpoint {
            "query" => "time=0",
            "query_range" => "start=0&end=1&step=1s",
            _ => unreachable!("unsupported endpoint {endpoint}"),
        };
        client
            .get(&format!(
                "/v1/prometheus/api/v1/{endpoint}?query={}&{bounds}",
                encode(query)
            ))
            .header("x-greptime-hints", "query.experimental_native_promql=true")
            .send()
            .await
    }

    async fn assert_denied(res: TestResponse, context: &str) {
        assert_eq!(res.status(), StatusCode::FORBIDDEN, "{context}");
        let body = serde_json::from_str::<PrometheusJsonResponse>(&res.text().await).unwrap();
        let error = body.error.as_deref().unwrap_or_default();
        assert_eq!(body.status, "error", "{context}: {error}");
        assert_eq!(
            body.error_type.as_deref(),
            Some("PermissionDenied"),
            "{context}: {error}"
        );
        assert!(error.contains("not authorized"), "{context}: {error}");
    }

    let static_ok = "topk(scalar(auth_limit_ok), auth_value) * 1";
    let static_denied = "topk(scalar(auth_limit_deny), auth_value) * 1";
    let static_denied_regex = r#"topk(scalar(auth_limit_deny), {__name__=~"auth_value"}) * 1"#;
    let static_denied_queries = [
        static_denied,
        static_denied_regex,
        r#"topk(scalar(auth_limit_deny), {__name__=~"auth_value.*"}) * 1"#,
        r#"topk(scalar(auth_limit_deny), {__name__=~"auth_missing.*"}) * 1"#,
    ];
    let discovery_ok = r#"topk(scalar({__name__=~"auth_limit_ok"}), auth_value) * 1"#;
    // The regex sits in topk's parameter, which HTTP input splitting does not reach; bounded
    // discovery drops the denied table, so the readable match still succeeds.
    let discovery_mixed = r#"topk(scalar({__name__=~"auth_limit_.*"}), auth_value) * 1"#;

    let instant_expected = json!({
        "resultType": "vector",
        "result": [{"metric": {"host": "b"}, "value": [0.0, "7.0"]}]
    });
    let range_expected = json!({
        "resultType": "matrix",
        "result": [{"metric": {"host": "b"}, "values": [[0.0, "7.0"], [1.0, "7.0"]]}]
    });

    for (endpoint, expected) in [
        ("query", &instant_expected),
        ("query_range", &range_expected),
    ] {
        for query in [static_ok, discovery_ok, discovery_mixed] {
            let res = prom_request(&client, endpoint, query).await;
            assert_eq!(res.status(), StatusCode::OK, "{endpoint}: {query}");
            let body = serde_json::from_str::<PrometheusJsonResponse>(&res.text().await).unwrap();
            assert_eq!(
                body.status, "success",
                "{endpoint}: {query}: {:?}",
                body.error
            );
            assert_eq!(
                &serde_json::to_value(&body.data).unwrap(),
                expected,
                "{endpoint}: {query}"
            );
            assert!(
                executes_fused_series(&observer.take_plan()),
                "{endpoint}: {query} did not execute the native route"
            );
        }
        for query in static_denied_queries {
            let res = prom_request(&client, endpoint, query).await;
            let context = format!("{endpoint}: {query}");
            assert_denied(res, &context).await;
        }
    }

    async fn sql_request(client: &TestClient, sql: &str) -> TestResponse {
        client.post("/v1/sql").form(&[("sql", sql)]).send().await
    }

    fn tql_rows(body: &str) -> Vec<(i64, String, f64)> {
        let body: Value = serde_json::from_str(body).unwrap();
        let records = &body["output"][0]["records"];
        let columns = records["schema"]["column_schemas"].as_array().unwrap();
        let ts = columns
            .iter()
            .position(|column| {
                column["data_type"]
                    .as_str()
                    .is_some_and(|data_type| data_type.starts_with("Timestamp"))
            })
            .unwrap();
        let host = columns
            .iter()
            .position(|column| column["name"].as_str() == Some("host"))
            .unwrap();
        let value = columns
            .iter()
            .position(|column| column["data_type"].as_str() == Some("Float64"))
            .unwrap();
        let mut rows = records["rows"]
            .as_array()
            .unwrap()
            .iter()
            .map(|row| {
                (
                    row[ts].as_i64().unwrap(),
                    row[host].as_str().unwrap().to_string(),
                    row[value].as_f64().unwrap(),
                )
            })
            .collect::<Vec<_>>();
        rows.sort_by(|left, right| (left.0, &left.1).cmp(&(right.0, &right.1)));
        rows
    }

    let tql_expected = vec![(0, "b".to_string(), 7.0), (1000, "b".to_string(), 7.0)];
    for query in [static_ok, discovery_ok, discovery_mixed] {
        let sql = format!("TQL EVAL (0, 1, '1s') {query}");
        let res = sql_request(&client, &sql).await;
        assert_eq!(res.status(), StatusCode::OK, "{sql}");
        let body = res.text().await;
        assert_eq!(tql_rows(&body), tql_expected, "{sql}: {body}");
    }

    for query in [static_denied, static_denied_regex] {
        let sql = format!("TQL EVAL (0, 0, '1s') {query}");
        let res = sql_request(&client, &sql).await;
        assert_eq!(res.status(), StatusCode::FORBIDDEN, "{sql}");
        let body = serde_json::from_str::<ErrorResponse>(&res.text().await).unwrap();
        assert_eq!(
            body.code(),
            ErrorCode::PermissionDenied as u32,
            "{sql}: {}",
            body.error()
        );
        assert!(
            body.error().contains("not authorized"),
            "{sql}: {}",
            body.error()
        );
    }

    instance.guard.remove_all().await;
}

async fn native_promql_standalone(
    name: &str,
    store_type: StorageType,
    parallelism: usize,
    plugins: Plugins,
) -> tests_integration::standalone::GreptimeDbStandalone {
    tests_integration::standalone::GreptimeDbStandaloneBuilder::new(name)
        .with_default_store_type(store_type)
        .with_query_options(QueryOptions {
            experimental_native_promql: true,
            parallelism,
            ..Default::default()
        })
        .with_plugin(plugins)
        .build()
        .await
}

/// A selector over two metrics is one expression on the native route: `scalar` over both is a
/// single unlabeled NaN series, and `sum` over both reads `a = 2` and `b = 20` as 22.
pub async fn test_prometheus_native_query_range_scalar(store_type: StorageType) {
    let plugins = Plugins::default();
    let observer = Arc::new(PromRouteObserver::default());
    plugins.insert::<PromQueryInterceptorRef<servers::error::Error>>(observer.clone());
    let mut instance =
        native_promql_standalone("promql_native_query_range_scalar", store_type, 0, plugins).await;
    let client = prom_client(&instance).await;

    for sql in [
        "CREATE TABLE a_phy (ts TIMESTAMP TIME INDEX, val DOUBLE) ENGINE=metric WITH ('physical_metric_table' = 'true')",
        "CREATE TABLE a (host STRING, ts TIMESTAMP TIME INDEX, val DOUBLE, PRIMARY KEY (host)) ENGINE=metric WITH ('on_physical_table' = 'a_phy')",
        "CREATE TABLE b (host STRING, ts TIMESTAMP TIME INDEX, val DOUBLE, PRIMARY KEY (host)) ENGINE=metric WITH ('on_physical_table' = 'a_phy')",
        "INSERT INTO a (host, val, ts) VALUES ('h', 2, 0)",
        "INSERT INTO b (host, val, ts) VALUES ('h', 20, 0)",
    ] {
        let res = client
            .get(&format!("/v1/sql?db=public&sql={}", encode(sql)))
            .send()
            .await;
        assert_eq!(res.status(), StatusCode::OK, "{sql}");
    }

    for (query, expected) in [
        (
            r#"scalar({__name__=~"a|b"})"#,
            json!({"resultType":"matrix","result":[{"metric":{},"values":[[0.0,"NaN"]]}]}),
        ),
        (
            r#"sum({__name__=~"a|b"})"#,
            json!({"resultType":"matrix","result":[{"metric":{},"values":[[0.0,"22.0"]]}]}),
        ),
    ] {
        let res = client
            .get(&format!(
                "/v1/prometheus/api/v1/query_range?query={}&start=0&end=0&step=1s",
                encode(query)
            ))
            .header("x-greptime-hints", "query.experimental_native_promql=true")
            .send()
            .await;
        assert_eq!(res.status(), StatusCode::OK, "{query}");
        let body = serde_json::from_str::<PrometheusJsonResponse>(&res.text().await).unwrap();
        assert_eq!(body.status, "success", "{query}: {:?}", body.error);
        assert_eq!(
            serde_json::to_value(&body.data).unwrap(),
            expected,
            "{query}"
        );
        assert!(
            executes_fused_series(&observer.take_plan()),
            "`{query}` did not execute the native fused-series route"
        );
    }

    instance.guard.remove_all().await;
}

/// A bare selector over two metrics whose single value fields and timestamp precisions differ
/// answers both metrics, named and labeled, at the same instant on both endpoints.
pub async fn test_prometheus_native_bare_selector_mixed_fields_and_units(store_type: StorageType) {
    let plugins = Plugins::default();
    let observer = Arc::new(PromRouteObserver::default());
    plugins.insert::<PromQueryInterceptorRef<servers::error::Error>>(observer.clone());
    let mut instance =
        native_promql_standalone("promql_native_bare_mixed_units", store_type, 0, plugins).await;
    let client = prom_client(&instance).await;

    for sql in [
        "CREATE TABLE bare_phy_ms (ts TIMESTAMP(3) TIME INDEX, v DOUBLE) ENGINE=metric WITH ('physical_metric_table' = '')",
        "CREATE TABLE bare_phy_us (ts TIMESTAMP(6) TIME INDEX, w DOUBLE) ENGINE=metric WITH ('physical_metric_table' = '')",
        "CREATE TABLE bare_a (host STRING NULL, ts TIMESTAMP(3) NOT NULL, v DOUBLE NULL, TIME INDEX (ts), PRIMARY KEY (host)) ENGINE=metric WITH ('on_physical_table' = 'bare_phy_ms')",
        "CREATE TABLE bare_b (host STRING NULL, ts TIMESTAMP(6) NOT NULL, w DOUBLE NULL, TIME INDEX (ts), PRIMARY KEY (host)) ENGINE=metric WITH ('on_physical_table' = 'bare_phy_us')",
        "INSERT INTO bare_a (host, ts, v) VALUES ('a', 1000, 2)",
        "INSERT INTO bare_b (host, ts, w) VALUES ('b', 1001999, 20)",
    ] {
        let res = client
            .get(&format!("/v1/sql?db=public&sql={}", encode(sql)))
            .send()
            .await;
        assert_eq!(res.status(), StatusCode::OK, "{sql}");
    }

    let query = r#"{__name__=~"bare_a|bare_b"}"#;
    let expected = [("bare_a", "a", "2.0"), ("bare_b", "b", "20.0")];
    let assert_series = |result_type: &str, value_key: &str, data: &Value| {
        assert_eq!(data["resultType"], result_type, "{data}");
        let result = data["result"].as_array().unwrap();
        assert_eq!(expected.len(), result.len(), "{data}");
        let mut by_name = BTreeMap::new();
        for series in result {
            let metric = series["metric"].clone();
            let name = metric["__name__"]
                .as_str()
                .unwrap_or_else(|| panic!("series has no name: {data}"))
                .to_string();
            assert!(
                by_name
                    .insert(name.clone(), (metric, series[value_key].clone()))
                    .is_none(),
                "duplicate series {name}: {data}"
            );
        }
        for &(name, host, value) in &expected {
            let (metric, actual) = by_name
                .get(name)
                .unwrap_or_else(|| panic!("missing series {name}: {data}"));
            assert_eq!(&json!({"__name__": name, "host": host}), metric, "{data}");
            let expected_value = match value_key {
                "value" => json!([2.0, value]),
                "values" => json!([[2.0, value]]),
                other => panic!("unexpected value key {other}"),
            };
            assert_eq!(&expected_value, actual, "{data}");
        }
    };

    let res = client
        .get(&format!(
            "/v1/prometheus/api/v1/query?query={}&time=2",
            encode(query)
        ))
        .header("x-greptime-hints", "query.experimental_native_promql=true")
        .send()
        .await;
    assert_eq!(res.status(), StatusCode::OK, "instant bare selector");
    let body = serde_json::from_str::<PrometheusJsonResponse>(&res.text().await).unwrap();
    assert_eq!(body.status, "success", "instant: {:?}", body.error);
    assert_series(
        "vector",
        "value",
        &serde_json::to_value(&body.data).unwrap(),
    );
    assert!(
        executes_fused_series(&observer.take_plan()),
        "instant bare selector did not execute the native route"
    );

    let res = client
        .get(&format!(
            "/v1/prometheus/api/v1/query_range?query={}&start=2&end=2&step=1s",
            encode(query)
        ))
        .header("x-greptime-hints", "query.experimental_native_promql=true")
        .send()
        .await;
    assert_eq!(res.status(), StatusCode::OK, "range bare selector");
    let body = serde_json::from_str::<PrometheusJsonResponse>(&res.text().await).unwrap();
    assert_eq!(body.status, "success", "range: {:?}", body.error);
    assert_series(
        "matrix",
        "values",
        &serde_json::to_value(&body.data).unwrap(),
    );
    assert!(
        executes_fused_series(&observer.take_plan()),
        "range bare selector did not execute the native route"
    );

    instance.guard.remove_all().await;
}

/// Native non-bare expressions with several discovery selectors are evaluated as written and
/// authorized per discovered table, while operation, static target, legacy and bare-selector
/// gates remain enforced.
#[tokio::test(flavor = "multi_thread")]
async fn test_prometheus_native_multi_discovery_permissions() {
    struct Checker {
        deny_operation: AtomicBool,
    }

    impl auth::PermissionChecker for Checker {
        fn check_permission(
            &self,
            _: auth::UserInfoRef,
            req: auth::PermissionReq,
        ) -> auth::error::Result<auth::PermissionResp> {
            if self.deny_operation.load(Ordering::Relaxed)
                && matches!(req, auth::PermissionReq::Action(auth::PROMQL_QUERY))
            {
                return Ok(auth::PermissionResp::Reject);
            }
            Ok(auth::PermissionResp::Allow)
        }

        fn check_permission_with_table_targets(
            &self,
            _: auth::UserInfoRef,
            req: auth::PermissionReq,
            targets: auth::PermissionTableTargets,
            _: Option<&str>,
        ) -> auth::error::Result<auth::PermissionResp> {
            let denied = matches!(req, auth::PermissionReq::Action(auth::PROMQL_QUERY))
                && (self.deny_operation.load(Ordering::Relaxed)
                    || match targets {
                        auth::PermissionTableTargets::Unresolved => true,
                        auth::PermissionTableTargets::Resolved(targets) => {
                            targets.iter().any(|target| target.table == "deny_secret")
                        }
                    });
            Ok(if denied {
                auth::PermissionResp::Reject
            } else {
                auth::PermissionResp::Allow
            })
        }
    }

    async fn query_range(client: &TestClient, query: &str, native: bool) -> TestResponse {
        client
            .get(&format!(
                "/v1/prometheus/api/v1/query_range?query={}&start=0&end=0&step=1s",
                encode(query)
            ))
            .header(
                "x-greptime-hints",
                if native {
                    "query.experimental_native_promql=true"
                } else {
                    "query.experimental_native_promql=false"
                },
            )
            .send()
            .await
    }

    async fn assert_denied(client: &TestClient, query: &str, native: bool, context: &str) {
        let res = query_range(client, query, native).await;
        assert_eq!(res.status(), StatusCode::FORBIDDEN, "{context}");
        let body = serde_json::from_str::<PrometheusJsonResponse>(&res.text().await).unwrap();
        assert_eq!(body.status, "error", "{context}");
        assert_eq!(
            body.error_type.as_deref(),
            Some("PermissionDenied"),
            "{context}"
        );
    }

    let checker = Arc::new(Checker {
        deny_operation: AtomicBool::new(false),
    });
    let observer = Arc::new(PromRouteObserver::default());
    let plugins = Plugins::default();
    plugins.insert::<auth::PermissionCheckerRef>(checker.clone());
    plugins.insert::<PromQueryInterceptorRef<servers::error::Error>>(observer.clone());
    let mut instance = native_promql_standalone(
        "prom_native_multi_discovery_permissions",
        StorageType::File,
        0,
        plugins,
    )
    .await;
    let client = prom_client(&instance).await;

    for sql in [
        "CREATE TABLE perm_phy (ts TIMESTAMP TIME INDEX, val DOUBLE) ENGINE=metric WITH ('physical_metric_table' = 'true')",
        "CREATE TABLE allow_left_1 (host STRING, ts TIMESTAMP TIME INDEX, val DOUBLE, PRIMARY KEY (host)) ENGINE=metric WITH ('on_physical_table' = 'perm_phy')",
        "CREATE TABLE allow_left_2 (host STRING, ts TIMESTAMP TIME INDEX, val DOUBLE, PRIMARY KEY (host)) ENGINE=metric WITH ('on_physical_table' = 'perm_phy')",
        "CREATE TABLE allow_right_1 (host STRING, ts TIMESTAMP TIME INDEX, val DOUBLE, PRIMARY KEY (host)) ENGINE=metric WITH ('on_physical_table' = 'perm_phy')",
        "CREATE TABLE allow_right_2 (host STRING, ts TIMESTAMP TIME INDEX, val DOUBLE, PRIMARY KEY (host)) ENGINE=metric WITH ('on_physical_table' = 'perm_phy')",
        "CREATE TABLE deny_secret (host STRING, ts TIMESTAMP TIME INDEX, val DOUBLE, PRIMARY KEY (host)) ENGINE=metric WITH ('on_physical_table' = 'perm_phy')",
        "INSERT INTO allow_left_1 (host, val, ts) VALUES ('h', 1, 0)",
        "INSERT INTO allow_left_2 (host, val, ts) VALUES ('h', 2, 0)",
        "INSERT INTO allow_right_1 (host, val, ts) VALUES ('h', 10, 0)",
        "INSERT INTO allow_right_2 (host, val, ts) VALUES ('h', 20, 0)",
        "INSERT INTO deny_secret (host, val, ts) VALUES ('h', 1000, 0)",
    ] {
        let res = client
            .get(&format!("/v1/sql?db=public&sql={}", encode(sql)))
            .send()
            .await;
        assert_eq!(res.status(), StatusCode::OK, "{sql}");
    }

    let dual_regex = r#"sum({__name__=~"allow_left_.*"}) + sum({__name__=~"allow_right_.*"})"#;
    let restricted =
        r#"sum({__name__=~"allow_left_.*|deny_secret"}) + sum({__name__=~"allow_right_.*"})"#;
    let expected = json!({
        "resultType": "matrix",
        "result": [{"metric": {}, "values": [[0.0, "33.0"]]}]
    });
    for query in [dual_regex, restricted] {
        let res = query_range(&client, query, true).await;
        assert_eq!(res.status(), StatusCode::OK, "{query}");
        let text = res.text().await;
        assert!(
            !text.contains("deny_secret") && !text.contains("1000"),
            "{query}: {text}"
        );
        let body = serde_json::from_str::<PrometheusJsonResponse>(&text).unwrap();
        assert_eq!(body.status, "success", "{query}: {:?}", body.error);
        assert_eq!(
            serde_json::to_value(&body.data).unwrap(),
            expected,
            "{query}"
        );
        assert!(
            executes_fused_series(&observer.take_plan()),
            "{query} did not execute the native fused-series route"
        );
    }

    let static_denied =
        r#"deny_secret + {__name__=~"allow_left_.*"} + {__name__=~"allow_right_.*"}"#;
    assert_denied(&client, static_denied, true, static_denied).await;

    checker.deny_operation.store(true, Ordering::Relaxed);
    assert_denied(&client, dual_regex, true, "denied operation").await;
    checker.deny_operation.store(false, Ordering::Relaxed);

    let unresolvable = r#"sum({__name__=~"allow_left_.*"}) + info(allow_left_1, {__schema__="public", version="v1"})"#;
    assert_denied(&client, unresolvable, true, unresolvable).await;

    assert_denied(&client, dual_regex, false, "legacy dual regex").await;

    let bare = r#"{__name__=~"allow_left_.*|deny_secret"}"#;
    assert_denied(&client, bare, true, "native bare selector").await;

    instance.guard.remove_all().await;
}

async fn prom_client(instance: &tests_integration::standalone::GreptimeDbStandalone) -> TestClient {
    let server = build_test_prom_server(instance.fe_instance().clone(), false, None)
        .with_greptime_config_options(instance.opts.datanode_options().to_toml().unwrap())
        .build();
    TestClient::new(server.build(server.make_app()).unwrap()).await
}

/// The fused node `node` is, as its own line renders it.
fn describe_node(node: &Arc<dyn ExecutionPlan>) -> String {
    datafusion::physical_plan::displayable(node.as_ref())
        .one_line()
        .to_string()
}

/// The fused nodes of one request, as their own node lines render them, for a failure message.
fn describe_nodes(nodes: &[Arc<dyn ExecutionPlan>]) -> Vec<String> {
    nodes
        .iter()
        .map(|node| {
            datafusion::physical_plan::displayable(node.as_ref())
                .one_line()
                .to_string()
        })
        .collect()
}

/// Keeps the native fused node and the raw scan the request executed, for the figures only they
/// record.
///
/// The two are observed from different plans: the fused node is the frontend's, while the raw scan
/// is the one the region planned for the statement's raw read. Uses the existing
/// [`PhysicalPlanWrapper`] hook, which runs per plan; `clear` before a query and `take`/`take_scan`
/// after its body is drained keep each query reading only the nodes it ran.
#[derive(Default)]
struct NativeFusedObserver(
    Mutex<Vec<Arc<dyn ExecutionPlan>>>,
    Mutex<Vec<Arc<dyn ExecutionPlan>>>,
);

impl NativeFusedObserver {
    fn install() -> (Arc<Self>, Plugins) {
        let observer = Arc::new(Self::default());
        let plugins = Plugins::default();
        let wrapper: PhysicalPlanWrapperRef = observer.clone();
        plugins.insert(wrapper);
        (observer, plugins)
    }

    /// Drops both what an earlier request captured: its fused node and its raw scan.
    fn clear(&self) {
        self.0.lock().unwrap().clear();
        self.1.lock().unwrap().clear();
    }

    /// The one fused node the request just executed.
    fn take(&self, context: &str) -> Arc<dyn ExecutionPlan> {
        let mut captured = std::mem::take(&mut *self.0.lock().unwrap());
        assert_eq!(
            captured.len(),
            1,
            "`{context}`: the request executed {} fused nodes: {:?}",
            captured.len(),
            describe_nodes(&captured)
        );
        captured.remove(0)
    }

    /// The fused node that ran the statement's own tree.
    ///
    /// A statement whose metadata drop is collected runs a canonical boundary: the producer runs the
    /// tree on each scan partition and the consumer above the router only converts the assembled
    /// frames into the statement's rows. Every figure below is read off the producer, because it is
    /// the node that binds the source, reads the scan and reports the partitions it ran on; a
    /// statement with nothing collected runs that node alone.
    fn take_statement(&self, context: &str) -> Arc<dyn ExecutionPlan> {
        let mut captured = std::mem::take(&mut *self.0.lock().unwrap());
        assert!(
            !captured.is_empty(),
            "`{context}`: the request executed no fused node, so it left the native route"
        );
        // At most the pair a boundary is: one producer and the consumer above it.
        assert!(
            captured.len() <= 2,
            "`{context}`: the request executed {} fused nodes: {:?}",
            captured.len(),
            describe_nodes(&captured)
        );
        if let Some(index) = captured
            .iter()
            .position(|node| promql::extension_plan::is_canonical_producer_exec(node.as_ref()))
        {
            return captured.remove(index);
        }
        captured.remove(0)
    }

    /// The one raw scan the request just executed.
    ///
    /// The fused node reads its region through a router over a merge scan, whose region half is
    /// dispatched rather than nested: the plan below the fused node is the router and the merge
    /// scan, so the raw scan the statement read is taken from the plan the region planned for it
    /// instead of by walking down from the fused node.
    fn take_scan(&self, context: &str) -> Arc<dyn ExecutionPlan> {
        let mut captured = std::mem::take(&mut *self.1.lock().unwrap());
        assert_eq!(
            captured.len(),
            1,
            "`{context}`: the request executed {} series scans: {captured:?}",
            captured.len()
        );
        captured.remove(0)
    }

    /// Every fused node the request just executed.
    ///
    /// A statement the route answers with one node yields one; a split aggregate yields the
    /// partial producer and the final consumer, which are two separate executions.
    fn take_all(&self, context: &str) -> Vec<Arc<dyn ExecutionPlan>> {
        let captured = std::mem::take(&mut *self.0.lock().unwrap());
        assert!(
            !captured.is_empty(),
            "`{context}`: the request executed no fused node, so it left the native route"
        );
        captured
    }
}

impl PhysicalPlanWrapper for NativeFusedObserver {
    fn wrap(
        &self,
        origin: Arc<dyn ExecutionPlan>,
        _ctx: QueryContextRef,
    ) -> Arc<dyn ExecutionPlan> {
        let mut stack = vec![origin.clone()];
        while let Some(node) = stack.pop() {
            if node.name() == "FusedSeriesExec" {
                self.0.lock().unwrap().push(Arc::clone(&node));
            } else if node
                .downcast_ref::<table::table::scan::SeriesScanExec>()
                .is_some()
            {
                self.1.lock().unwrap().push(Arc::clone(&node));
            }
            stack.extend(node.children().into_iter().cloned());
        }
        origin
    }
}

/// Verifies the native route's plan and complete result against the legacy one.
///
/// The fixture is four pk-disjoint insert batches, each persisted by its own flush, so the scan has
/// four series batches to distribute over the four partitions the query asks for.
pub async fn test_native_promql_route_plans_the_query(store_type: StorageType) {
    let (observer, plugins) = NativeFusedObserver::install();
    let mut instance =
        native_promql_standalone("promql_native_route_plan", store_type, 4, plugins).await;
    let frontend = instance.fe_instance();

    // The relaxed TWCS thresholds keep the four flushed files from being compacted back into one
    // unit of work, so four file ranges reach the scan.
    for sql in [
        "CREATE TABLE native_demo (ts TIMESTAMP TIME INDEX, val DOUBLE, host STRING, PRIMARY KEY (host)) WITH ('compaction.type' = 'twcs', 'compaction.twcs.active_window.trigger_file_num' = '100', 'compaction.twcs.inactive_window.trigger_file_num' = '100')",
        "CREATE TABLE native_rate (ts TIMESTAMP TIME INDEX, val DOUBLE, host STRING, PRIMARY KEY (host)) WITH ('compaction.type' = 'twcs', 'compaction.twcs.active_window.trigger_file_num' = '100', 'compaction.twcs.inactive_window.trigger_file_num' = '100')",
    ] {
        execute_sql_and_expect(frontend, sql, "Affected Rows: 0").await;
    }
    for (first, second) in [(0, 1), (2, 3), (4, 5), (6, 7)] {
        let values = [first, second]
            .into_iter()
            .map(|host| {
                format!(
                    "('h{host}', {}.0, 0), ('h{host}', {}.0, 1000)",
                    host + 1,
                    host + 2
                )
            })
            .collect::<Vec<_>>()
            .join(", ");
        execute_sql_and_expect(
            frontend,
            &format!("INSERT INTO native_demo(host, val, ts) VALUES {values}"),
            "Affected Rows: 4",
        )
        .await;
        // One 0 -> 3 increment between the two samples.
        let values = [first, second]
            .into_iter()
            .map(|host| format!("('h{host}', 0.0, 0), ('h{host}', 3.0, 1000)"))
            .collect::<Vec<_>>()
            .join(", ");
        execute_sql_and_expect(
            frontend,
            &format!("INSERT INTO native_rate(host, val, ts) VALUES {values}"),
            "Affected Rows: 4",
        )
        .await;
        // Flushing before the next pair keeps every round a separate persisted batch.
        tests_integration::test_util::execute_sql(frontend, "ADMIN FLUSH_TABLE('native_demo')")
            .await;
        tests_integration::test_util::execute_sql(frontend, "ADMIN FLUSH_TABLE('native_rate')")
            .await;
    }

    assert_raw_scan_fused_formats(&observer, frontend).await;

    for (query, start, end, expected, scan_partitions) in [
        (
            "1 + 2",
            "0",
            "2",
            vec![
                (Vec::new(), 0_i64, 3.0),
                (Vec::new(), 1_000, 3.0),
                (Vec::new(), 2_000, 3.0),
            ],
            None,
        ),
        (
            "-1",
            "0",
            "2",
            vec![
                (Vec::new(), 0_i64, -1.0),
                (Vec::new(), 1_000, -1.0),
                (Vec::new(), 2_000, -1.0),
            ],
            None,
        ),
        (
            "native_demo * 100",
            "0",
            "2",
            fixture_rows(|value| value * 100.0),
            Some(4),
        ),
        (
            "100 / native_demo",
            "0",
            "2",
            fixture_rows(|value| 100.0 / value),
            Some(4),
        ),
        (
            "-native_demo",
            "0",
            "2",
            fixture_rows(|value| -value),
            Some(4),
        ),
        // The counter rises 0 -> 3 between ts 0 and 1s and is evaluated at 1s: the inferred zero
        // point and the evaluation instant both sit on a sample, so neither edge is extrapolated and
        // (3 / 300s) * 100 = 1.
        (
            "rate(native_rate[5m]) * 100",
            "1",
            "1",
            (0..8)
                .map(|host| (vec![("host".to_string(), format!("h{host}"))], 1_000, 1.0))
                .collect::<Vec<PromqlRow>>(),
            Some(4),
        ),
    ] {
        // Only the node this query ran is read: the previous request's capture is dropped first.
        observer.clear();
        // Every fixture series carries one tag; a constant carries none.
        let tags: &[&str] = if scan_partitions.is_some() {
            &["host"]
        } else {
            &[]
        };
        let (plan, schema, rows) = promql_output(frontend, query, Some(true), start, end).await;
        assert_rows_eq(&rows, &expected, query);
        assert_native_result_schema(&schema, tags, query, query);
        // The body is drained, so every partition has finished and the node this statement ran is
        // complete; its own registrations - not the flat set the JSON view reads - carry the
        // per-partition figures.
        let exec = observer.take_statement(query);
        assert_native_plan(&plan, &exec, scan_partitions, query);
        // The fixture scans in four partitions; a vector's frontend fused node and its one child
        // each run one partition, while a constant has no child.
        let child_partitions = scan_partitions.map(|_| 1);
        assert_native_partition_output(&exec, 1, child_partitions, expected.len(), query);

        // A request that turns the route off runs the legacy pipeline, which must answer with the
        // same rows. The engine default is on here, so the request value is what selects the route.
        let (legacy_plan, legacy_schema, legacy_rows) =
            promql_output(frontend, query, Some(false), start, end).await;
        assert!(
            !executes_fused_series(&legacy_plan),
            "`{query}` with the route turned off executed the fused plan"
        );
        assert_rows_eq(&legacy_rows, &expected, query);
        assert_legacy_result_schema(&legacy_schema, tags, query);
        // Both routes report the time column and one Float64 value. The native route names that
        // value after the expression, so the constant cases agree by role, not by header name.
        if scan_partitions.is_none() {
            assert_eq!(
                2,
                schema.fields().len(),
                "`{query}`: native constant schema"
            );
            assert_eq!(
                2,
                legacy_schema.fields().len(),
                "`{query}`: legacy constant schema"
            );
            assert_eq!(
                schema.field(0).data_type(),
                legacy_schema.field(0).data_type(),
                "`{query}`: time column type"
            );
            assert_eq!(
                &DataType::Float64,
                schema.field(1).data_type(),
                "`{query}`: native value type"
            );
            assert_eq!(
                &DataType::Float64,
                legacy_schema.field(1).data_type(),
                "`{query}`: legacy value type"
            );
        }
    }

    // A vector that matches no series is a typed empty result, not a constant: both routes still
    // report the time, value and tag columns, and the native route still plans its one scan. What
    // such a plan reports per partition is deliberately not read: an empty input may be pruned to a
    // different partition layout than the four non-empty queries above.
    let query = "native_demo{host=\"absent\"} * 100";
    observer.clear();
    let (plan, schema, rows) = promql_output(frontend, query, Some(true), "0", "2").await;
    assert!(rows.is_empty(), "`{query}` reported {} rows", rows.len());
    assert_native_result_schema(&schema, &["host"], query, query);
    assert!(
        executes_fused_series(&plan),
        "`{query}` did not execute the fused route"
    );
    let fused_nodes = plan_nodes_named(&plan, "FusedSeriesExec");
    // The drop `* 100` makes over these fixture tables' nullable tag column is collected, so the
    // native plan is that boundary: the producer that runs the tree and the consumer above it. An
    // empty match changes which series are read, not which stages the statement is lowered into.
    assert!(
        (1..=2).contains(&fused_nodes.len()),
        "`{query}`: expected one fused node or the boundary's pair: {fused_nodes:?}"
    );
    let scans = plan_nodes_named(&plan, "SeriesScanExec");
    assert_eq!(
        scans.len(),
        1,
        "`{query}`: an empty vector must read exactly one scan: {scans:?}"
    );
    // The body is drained, so the one fused node the request ran has finished. Its own child list is
    // what says how many plans it reads, and its own line is where the tree it ran is still one text:
    // the JSON view lists that tree's nodes as children of the operator, next to the plans it reads.
    let exec = observer.take_statement(query);
    assert_eq!(
        exec.children().len(),
        1,
        "`{query}`: an empty vector must read exactly one child"
    );
    let display = datafusion::physical_plan::displayable(exec.as_ref())
        .indent(false)
        .to_string();
    let tree = display
        .split_once("native_tree=[")
        .map(|(_, tree)| tree.to_string())
        .unwrap_or_else(|| panic!("`{query}`: the fused node renders no tree: {display}"));
    // The tree binds the one source instead of answering as a constant, whose tree binds no input.
    assert!(
        tree.contains("Input"),
        "`{query}`: the empty vector planned no input: {tree}"
    );
    assert_eq!(
        tree.matches("source=0").count(),
        1,
        "`{query}`: the tree does not read the one source: {tree}"
    );
    assert!(
        !tree.contains("source=1"),
        "`{query}`: the tree reads a second source: {tree}"
    );

    // Without the per-query hint the same statement runs the legacy pipeline, which must answer
    // with the same empty typed result.
    let (legacy_plan, legacy_schema, legacy_rows) =
        promql_output(frontend, query, Some(false), "0", "2").await;
    assert!(
        !executes_fused_series(&legacy_plan),
        "`{query}` with the route turned off executed the fused plan"
    );
    assert!(
        legacy_rows.is_empty(),
        "`{query}` with the route turned off reported {} rows",
        legacy_rows.len()
    );
    assert_legacy_result_schema(&legacy_schema, &["host"], query);

    instance.guard.remove_all().await;
}

pub async fn test_prometheus_label_replace_response(store_type: StorageType) {
    let (app, mut guard) =
        setup_test_prom_app_with_frontend(store_type, "prometheus_label_replace_response").await;
    let client = TestClient::new(app).await;

    let query = encode(r#"label_replace(demo, "host_copy", "$1", "host", "(.*)")"#);
    let res = client
        .get(&format!("/v1/prometheus/api/v1/query?query={query}&time=0"))
        .send()
        .await;

    assert_eq!(res.status(), StatusCode::OK);
    let body = res.json::<PrometheusJsonResponse>().await;
    assert_eq!(body.status, "success");
    assert_eq!(
        body.data,
        serde_json::from_value::<PrometheusResponse>(json!({
            "resultType": "vector",
            "result": [{
                "metric": {
                    "__name__": "demo",
                    "host": "host1",
                    "host_copy": "host1"
                },
                "value": [0.0, "1.1"]
            }]
        }))
        .unwrap()
    );

    // A series whose source value does not match keeps its labels, without `host_copy`.
    let query = encode(r#"label_replace(demo, "host_copy", "$1", "host", "other(.*)")"#);
    let res = client
        .get(&format!("/v1/prometheus/api/v1/query?query={query}&time=0"))
        .send()
        .await;

    assert_eq!(res.status(), StatusCode::OK);
    let body = res.json::<PrometheusJsonResponse>().await;
    assert_eq!(body.status, "success");
    assert_eq!(
        body.data,
        serde_json::from_value::<PrometheusResponse>(json!({
            "resultType": "vector",
            "result": [{
                "metric": {
                    "__name__": "demo",
                    "host": "host1"
                },
                "value": [0.0, "1.1"]
            }]
        }))
        .unwrap()
    );

    guard.remove_all().await;
}

pub async fn test_prom_http_api(store_type: StorageType) {
    common_telemetry::init_default_ut_logging();
    let (app, mut guard) = setup_test_prom_app_with_frontend(store_type, "promql_api").await;
    let client = TestClient::new(app).await;

    // format_query
    let res = client
        .get("/v1/prometheus/api/v1/format_query?query=foo/bar")
        .send()
        .await;
    assert_eq!(res.status(), StatusCode::OK);
    assert_eq!(
        res.text().await.as_str(),
        r#"{"status":"success","data":"foo / bar"}"#
    );

    // instant query
    let res = client
        .get("/v1/prometheus/api/v1/query?query=up&time=1")
        .send()
        .await;
    assert_eq!(res.status(), StatusCode::OK);
    let res = client
        .post("/v1/prometheus/api/v1/query?query=up&time=1")
        .header("Content-Type", "application/x-www-form-urlencoded")
        .send()
        .await;
    assert_eq!(res.status(), StatusCode::OK);

    // instant query 1+1
    let res = client
        .get("/v1/prometheus/api/v1/query?query=1%2B1&time=1")
        .send()
        .await;
    assert_eq!(res.status(), StatusCode::OK);
    let body = serde_json::from_str::<PrometheusJsonResponse>(&res.text().await).unwrap();
    assert_eq!(body.status, "success");
    assert_eq!(
        body.data,
        serde_json::from_value::<PrometheusResponse>(
            json!({"resultType":"scalar","result":[1.0,"2.0"]})
        )
        .unwrap()
    );

    // range query
    let res = client
        .get("/v1/prometheus/api/v1/query_range?query=up&start=1&end=100&step=5")
        .send()
        .await;
    assert_eq!(res.status(), StatusCode::OK);
    let res = client
        .post("/v1/prometheus/api/v1/query_range?query=up&start=1&end=100&step=5")
        .header("Content-Type", "application/x-www-form-urlencoded")
        .send()
        .await;
    assert_eq!(res.status(), StatusCode::OK);
    let res = client
        .post("/v1/prometheus/api/v1/query_range?query=count(count(up))&start=1&end=100&step=5")
        .header("Content-Type", "application/x-www-form-urlencoded")
        .send()
        .await;
    assert_eq!(res.status(), StatusCode::OK);
    // query a metric table backed by a physical table with nanosecond precision to ensure
    // time cast and __tsid path work with logical table aliasing.
    let res = client
        .get(
            "/v1/prometheus/api/v1/query_range?query=demo_metrics_with_nanos&start=0&end=10&step=1",
        )
        .send()
        .await;
    assert_eq!(res.status(), StatusCode::OK);
    let body = serde_json::from_str::<PrometheusJsonResponse>(&res.text().await).unwrap();
    assert_eq!(body.status, "success");
    let res = client
        .get("/v1/prometheus/api/v1/query_range?query=up&start=1&end=100&step=0.5")
        .send()
        .await;
    assert_eq!(res.status(), StatusCode::OK);
    let res = client
        .post("/v1/prometheus/api/v1/query_range?query=up&start=1&end=100&step=0.5")
        .header("Content-Type", "application/x-www-form-urlencoded")
        .send()
        .await;
    assert_eq!(res.status(), StatusCode::OK);

    // labels
    let res = client
        .get("/v1/prometheus/api/v1/labels?match[]=demo")
        .send()
        .await;
    assert_eq!(res.status(), StatusCode::OK);
    let res = client
        .post("/v1/prometheus/api/v1/labels?match[]=up")
        .header("Content-Type", "application/x-www-form-urlencoded")
        .send()
        .await;
    assert_eq!(res.status(), StatusCode::OK);
    let res = client
        .get("/v1/prometheus/api/v1/labels?match[]=demo&start=0")
        .send()
        .await;
    assert_eq!(res.status(), StatusCode::OK);
    let body = serde_json::from_str::<PrometheusJsonResponse>(&res.text().await).unwrap();
    assert_eq!(body.status, "success");
    assert_eq!(
        body.data,
        serde_json::from_value::<PrometheusResponse>(json!(["__name__", "host",])).unwrap()
    );

    // labels without match[] param
    let res = client.get("/v1/prometheus/api/v1/labels").send().await;
    assert_eq!(res.status(), StatusCode::OK);
    let body = serde_json::from_str::<PrometheusJsonResponse>(&res.text().await).unwrap();
    assert_eq!(body.status, "success");
    assert_eq!(
        body.data,
        serde_json::from_value::<PrometheusResponse>(json!([
            "__name__", "env", "host", "idc", "number",
        ]))
        .unwrap()
    );

    // labels query with multiple match[] params
    let res = client
        .get("/v1/prometheus/api/v1/labels?match[]=up&match[]=down")
        .send()
        .await;
    assert_eq!(res.status(), StatusCode::OK);
    let res = client
        .post("/v1/prometheus/api/v1/labels?match[]=up&match[]=down")
        .header("Content-Type", "application/x-www-form-urlencoded")
        .send()
        .await;
    assert_eq!(res.status(), StatusCode::OK);

    // series
    let res = client
        .get("/v1/prometheus/api/v1/series?match[]=demo{}&start=0&end=0")
        .send()
        .await;
    assert_eq!(res.status(), StatusCode::OK);
    let body = serde_json::from_str::<PrometheusJsonResponse>(&res.text().await).unwrap();
    assert_eq!(body.status, "success");

    let PrometheusResponse::Series(mut series) = body.data else {
        unreachable!()
    };
    let actual = series
        .remove(0)
        .into_iter()
        .collect::<BTreeMap<Column, String>>();
    let expected = BTreeMap::from([
        ("__name__".into(), "demo".to_string()),
        ("host".into(), "host1".to_string()),
    ]);
    assert_eq!(actual, expected);

    let res = client
        .post("/v1/prometheus/api/v1/series?match[]=up&match[]=down")
        .header("Content-Type", "application/x-www-form-urlencoded")
        .send()
        .await;
    assert_eq!(res.status(), StatusCode::OK);
    // An empty array will be deserialized into PrometheusResponse::Labels.
    // So here we compare the text directly.
    assert_eq!(res.text().await, r#"{"status":"success","data":[]}"#);

    // label values
    // should return error if there is no match[]
    let res = client
        .get("/v1/prometheus/api/v1/label/instance/values")
        .send()
        .await;
    assert_eq!(res.status(), StatusCode::BAD_REQUEST);
    let prom_resp = res.json::<PrometheusJsonResponse>().await;
    assert_eq!(prom_resp.status, "error");
    assert!(
        prom_resp
            .error
            .is_some_and(|err| err.eq_ignore_ascii_case("match[] parameter is required"))
    );
    assert!(
        prom_resp
            .error_type
            .is_some_and(|err| err.eq_ignore_ascii_case("InvalidArguments"))
    );

    // single match[]
    let res = client
        .get("/v1/prometheus/api/v1/label/host/values?match[]=demo&start=0&end=600")
        .send()
        .await;
    assert_eq!(res.status(), StatusCode::OK);
    let body = serde_json::from_str::<PrometheusJsonResponse>(&res.text().await).unwrap();
    assert_eq!(body.status, "success");
    assert_eq!(
        body.data,
        serde_json::from_value::<PrometheusResponse>(json!(["host1", "host2"])).unwrap()
    );

    // single match[]
    let res = client
        .get("/v1/prometheus/api/v1/label/host/values?match[]=demo&start=0&end=300")
        .send()
        .await;
    assert_eq!(res.status(), StatusCode::OK);
    let body = serde_json::from_str::<PrometheusJsonResponse>(&res.text().await).unwrap();
    assert_eq!(body.status, "success");
    assert_eq!(
        body.data,
        serde_json::from_value::<PrometheusResponse>(json!(["host1"])).unwrap()
    );

    // single match[] with __name__
    let res = client
        .get("/v1/prometheus/api/v1/label/host/values?match[]={__name__%3D%22demo%22}&start=0&end=300")
        .send()
        .await;
    assert_eq!(res.status(), StatusCode::OK);
    let body = serde_json::from_str::<PrometheusJsonResponse>(&res.text().await).unwrap();
    assert_eq!(body.status, "success");
    assert_eq!(
        body.data,
        serde_json::from_value::<PrometheusResponse>(json!(["host1"])).unwrap()
    );

    // single match[]
    let res = client
        .get("/v1/prometheus/api/v1/label/idc/values?match[]=demo_metrics_with_nanos&start=0&end=600")
        .send()
        .await;
    assert_eq!(res.status(), StatusCode::OK);
    let body = serde_json::from_str::<PrometheusJsonResponse>(&res.text().await).unwrap();
    assert_eq!(body.status, "success");
    assert_eq!(
        body.data,
        serde_json::from_value::<PrometheusResponse>(json!(["idc1"])).unwrap()
    );

    // match labels.
    let res = client
        .get("/v1/prometheus/api/v1/label/host/values?match[]=multi_labels{idc=\"idc1\", env=\"dev\"}&start=0&end=600")
        .send()
        .await;
    assert_eq!(res.status(), StatusCode::OK);
    let body = serde_json::from_str::<PrometheusJsonResponse>(&res.text().await).unwrap();
    assert_eq!(body.status, "success");
    assert_eq!(
        body.data,
        serde_json::from_value::<PrometheusResponse>(json!(["host1", "host2"])).unwrap()
    );

    // special labels
    let res = client
        .get("/v1/prometheus/api/v1/label/__schema__/values?start=0&end=600")
        .send()
        .await;
    assert_eq!(res.status(), StatusCode::OK);
    let body = serde_json::from_str::<PrometheusJsonResponse>(&res.text().await).unwrap();
    assert_eq!(body.status, "success");
    assert_eq!(
        body.data,
        serde_json::from_value::<PrometheusResponse>(json!([
            "greptime_private",
            "information_schema",
            "public"
        ]))
        .unwrap()
    );

    // special labels
    let res = client
        .get("/v1/prometheus/api/v1/label/__schema__/values?match[]=demo&start=0&end=600")
        .send()
        .await;
    assert_eq!(res.status(), StatusCode::OK);
    let body = serde_json::from_str::<PrometheusJsonResponse>(&res.text().await).unwrap();
    assert_eq!(body.status, "success");
    assert_eq!(
        body.data,
        serde_json::from_value::<PrometheusResponse>(json!(["public"])).unwrap()
    );

    // special labels
    let res = client
        .get("/v1/prometheus/api/v1/label/__database__/values?match[]=demo&start=0&end=600")
        .send()
        .await;
    assert_eq!(res.status(), StatusCode::OK);
    let body = serde_json::from_str::<PrometheusJsonResponse>(&res.text().await).unwrap();
    assert_eq!(body.status, "success");
    assert_eq!(
        body.data,
        serde_json::from_value::<PrometheusResponse>(json!(["public"])).unwrap()
    );

    // special labels
    let res = client
        .get("/v1/prometheus/api/v1/label/__database__/values?match[]=multi_labels{idc=\"idc1\", env=\"dev\"}&start=0&end=600")
        .send()
        .await;
    assert_eq!(res.status(), StatusCode::OK);
    let body = serde_json::from_str::<PrometheusJsonResponse>(&res.text().await).unwrap();
    assert_eq!(body.status, "success");
    assert_eq!(
        body.data,
        serde_json::from_value::<PrometheusResponse>(json!(["public"])).unwrap()
    );

    // match special labels.
    let res = client
        .get("/v1/prometheus/api/v1/label/host/values?match[]=multi_labels{__schema__=\"public\", idc=\"idc1\", env=\"dev\"}&start=0&end=600")
        .send()
        .await;
    assert_eq!(res.status(), StatusCode::OK);
    let body = serde_json::from_str::<PrometheusJsonResponse>(&res.text().await).unwrap();
    assert_eq!(body.status, "success");
    assert_eq!(
        body.data,
        serde_json::from_value::<PrometheusResponse>(json!(["host1", "host2"])).unwrap()
    );

    // match special labels.
    let res = client
        .get("/v1/prometheus/api/v1/label/host/values?match[]=multi_labels{__schema__=\"information_schema\", idc=\"idc1\", env=\"dev\"}&start=0&end=600")
        .send()
        .await;
    assert_eq!(res.status(), StatusCode::OK);
    let body = serde_json::from_str::<PrometheusJsonResponse>(&res.text().await).unwrap();
    assert_eq!(body.status, "success");
    assert_eq!(
        body.data,
        serde_json::from_value::<PrometheusResponse>(json!([])).unwrap()
    );

    // search field name
    let res = client
        .get("/v1/prometheus/api/v1/label/__field__/values?match[]=demo")
        .send()
        .await;
    assert_eq!(res.status(), StatusCode::OK);
    let body = serde_json::from_str::<PrometheusJsonResponse>(&res.text().await).unwrap();
    assert_eq!(body.status, "success");
    assert_eq!(
        body.data,
        serde_json::from_value::<PrometheusResponse>(json!(["val"])).unwrap()
    );

    // limit
    let res = client
        .get("/v1/prometheus/api/v1/label/host/values?match[]=demo&start=0&end=600&limit=1")
        .send()
        .await;
    assert_eq!(res.status(), StatusCode::OK);
    let body = serde_json::from_str::<PrometheusJsonResponse>(&res.text().await).unwrap();
    assert_eq!(body.status, "success");
    assert_eq!(
        body.data,
        serde_json::from_value::<PrometheusResponse>(json!(["host1"])).unwrap()
    );

    // limit 0
    let res = client
        .get("/v1/prometheus/api/v1/label/host/values?match[]=demo&start=0&end=600&limit=0")
        .send()
        .await;
    assert_eq!(res.status(), StatusCode::OK);
    let body = serde_json::from_str::<PrometheusJsonResponse>(&res.text().await).unwrap();
    assert_eq!(body.status, "success");
    assert_eq!(
        body.data,
        serde_json::from_value::<PrometheusResponse>(json!(["host1", "host2"])).unwrap()
    );

    // limit 10
    let res = client
        .get("/v1/prometheus/api/v1/label/host/values?match[]=demo&start=0&end=600&limit=10")
        .send()
        .await;
    assert_eq!(res.status(), StatusCode::OK);
    let body = serde_json::from_str::<PrometheusJsonResponse>(&res.text().await).unwrap();
    assert_eq!(body.status, "success");
    assert_eq!(
        body.data,
        serde_json::from_value::<PrometheusResponse>(json!(["host1", "host2"])).unwrap()
    );

    // special labels limit
    let res = client
        .get("/v1/prometheus/api/v1/label/__schema__/values?start=0&end=600&limit=2")
        .send()
        .await;
    assert_eq!(res.status(), StatusCode::OK);
    let body = serde_json::from_str::<PrometheusJsonResponse>(&res.text().await).unwrap();
    assert_eq!(body.status, "success");
    assert_eq!(
        body.data,
        serde_json::from_value::<PrometheusResponse>(json!([
            "greptime_private",
            "information_schema",
        ]))
        .unwrap()
    );

    // query an empty database should return nothing
    let res = client
        .get("/v1/prometheus/api/v1/label/host/values?match[]=demo&start=0&end=600")
        .header(GREPTIME_DB_HEADER_NAME.clone(), "nonexistent")
        .send()
        .await;
    assert_eq!(res.status(), StatusCode::OK);
    let body = serde_json::from_str::<PrometheusJsonResponse>(&res.text().await).unwrap();
    assert_eq!(body.status, "success");
    assert_eq!(
        body.data,
        serde_json::from_value::<PrometheusResponse>(json!([])).unwrap()
    );

    // db header will be overrode by `db` in param
    let res = client
        .get("/v1/prometheus/api/v1/label/host/values?match[]=demo&start=0&end=600&db=public")
        .header(GREPTIME_DB_HEADER_NAME.clone(), "nonexistent")
        .send()
        .await;
    assert_eq!(res.status(), StatusCode::OK);
    let body = serde_json::from_str::<PrometheusJsonResponse>(&res.text().await).unwrap();
    assert_eq!(body.status, "success");
    assert_eq!(
        body.data,
        serde_json::from_value::<PrometheusResponse>(json!(["host1", "host2"])).unwrap()
    );

    // multiple match[]
    let res = client
        .get("/v1/prometheus/api/v1/label/instance/values?match[]=up&match[]=system_metrics")
        .send()
        .await;
    assert_eq!(res.status(), StatusCode::OK);
    let prom_resp = res.json::<PrometheusJsonResponse>().await;
    assert_eq!(prom_resp.status, "success");
    assert!(prom_resp.error.is_none());
    assert!(prom_resp.error_type.is_none());

    // query non-string value
    let res = client
        .get("/v1/prometheus/api/v1/label/host/values?match[]=mito")
        .send()
        .await;
    assert_eq!(res.status(), StatusCode::OK);

    // query non-exist label in metric table
    let res = client
        .get("/v1/prometheus/api/v1/label/not_exist_label/values?match[]=demo&start=0&end=600")
        .send()
        .await;
    assert_eq!(res.status(), StatusCode::OK);
    let prom_resp = res.json::<PrometheusJsonResponse>().await;
    assert_eq!(prom_resp.status, "success");
    assert!(prom_resp.error.is_none() && prom_resp.error_type.is_none());
    assert_eq!(
        prom_resp.data,
        serde_json::from_value::<PrometheusResponse>(json!([])).unwrap()
    );

    // query `__name__` without match[]
    // create a physical table and a logical table
    let res = client
        .get("/v1/sql?sql=create table physical_table (`ts` timestamp time index, `message` string) with ('physical_metric_table' = 'true');")
        .send()
        .await;
    assert_eq!(res.status(), StatusCode::OK, "{:?}", res.text().await);
    let res = client
        .get("/v1/sql?sql=create table logic_table (`ts` timestamp time index, `message` string) with ('on_physical_table' = 'physical_table');")
        .send()
        .await;
    assert_eq!(res.status(), StatusCode::OK, "{:?}", res.text().await);
    // query `__name__`
    let res = client
        .get("/v1/prometheus/api/v1/label/__name__/values")
        .send()
        .await;
    assert_eq!(res.status(), StatusCode::OK);
    let prom_resp = res.json::<PrometheusJsonResponse>().await;
    assert_eq!(prom_resp.status, "success");
    assert!(prom_resp.error.is_none());
    assert!(prom_resp.error_type.is_none());
    assert_eq!(
        prom_resp.data,
        serde_json::from_value::<PrometheusResponse>(json!([
            "demo",
            "demo_metrics",
            "demo_metrics_with_nanos",
            "logic_table",
            "multi_labels",
        ]))
        .unwrap()
    );

    // query `__name__`
    let res = client
        .get("/v1/prometheus/api/v1/label/__name__/values?match[]={__name__=\"demo\"}")
        .send()
        .await;
    assert_eq!(res.status(), StatusCode::OK);
    let prom_resp = res.json::<PrometheusJsonResponse>().await;
    assert_eq!(prom_resp.status, "success");
    assert!(prom_resp.error.is_none());
    assert!(prom_resp.error_type.is_none());
    assert_eq!(
        prom_resp.data,
        serde_json::from_value::<PrometheusResponse>(json!(["demo",])).unwrap()
    );

    // query `__name__`
    let res = client
        .get("/v1/prometheus/api/v1/label/__name__/values?match[]={__name__=~\".*demo.*\"}")
        .send()
        .await;
    assert_eq!(res.status(), StatusCode::OK);
    let prom_resp = res.json::<PrometheusJsonResponse>().await;
    assert_eq!(prom_resp.status, "success");
    assert!(prom_resp.error.is_none());
    assert!(prom_resp.error_type.is_none());
    assert_eq!(
        prom_resp.data,
        serde_json::from_value::<PrometheusResponse>(json!([
            "demo",
            "demo_metrics",
            "demo_metrics_with_nanos",
        ]))
        .unwrap()
    );

    // query `__name__` by a matcher on an ordinary label: the metric engine
    // physical tables are scanned, so only metrics carrying the label value are
    // returned. `demo_metrics` shares `phy` with `demo` but has no `host` value.
    let res = client
        .get("/v1/prometheus/api/v1/label/__name__/values?match[]={host=\"host1\"}&start=0&end=600")
        .send()
        .await;
    let status = res.status();
    let text = res.text().await;
    assert_eq!(status, StatusCode::OK, "{text}");
    let prom_resp = serde_json::from_str::<PrometheusJsonResponse>(&text).unwrap();
    assert_eq!(prom_resp.status, "success");
    assert!(prom_resp.error.is_none());
    assert_eq!(
        prom_resp.data,
        serde_json::from_value::<PrometheusResponse>(json!(["demo", "multi_labels"])).unwrap()
    );

    // `__name__` matchers narrow the names the data resolved: `multi_labels`
    // also carries `idc="idc1"` but its name does not match.
    let res = client
        .get("/v1/prometheus/api/v1/label/__name__/values?match[]={__name__=~\"demo.*\", idc=\"idc1\"}&start=0&end=600")
        .send()
        .await;
    assert_eq!(res.status(), StatusCode::OK);
    let prom_resp = res.json::<PrometheusJsonResponse>().await;
    assert_eq!(prom_resp.status, "success");
    assert!(prom_resp.error.is_none());
    assert_eq!(
        prom_resp.data,
        serde_json::from_value::<PrometheusResponse>(json!([
            "demo_metrics",
            "demo_metrics_with_nanos",
        ]))
        .unwrap()
    );

    // The time range selects the series: `demo` carries `host="host2"` only at
    // t=600, so narrowing the range drops it while `multi_labels` at t=0 stays.
    let res = client
        .get("/v1/prometheus/api/v1/label/__name__/values?match[]={host=\"host2\"}&start=0&end=600")
        .send()
        .await;
    assert_eq!(res.status(), StatusCode::OK);
    let prom_resp = res.json::<PrometheusJsonResponse>().await;
    assert_eq!(
        prom_resp.data,
        serde_json::from_value::<PrometheusResponse>(json!(["demo", "multi_labels"])).unwrap()
    );
    let res = client
        .get("/v1/prometheus/api/v1/label/__name__/values?match[]={host=\"host2\"}&start=0&end=300")
        .send()
        .await;
    assert_eq!(res.status(), StatusCode::OK);
    let prom_resp = res.json::<PrometheusJsonResponse>().await;
    assert_eq!(
        prom_resp.data,
        serde_json::from_value::<PrometheusResponse>(json!(["multi_labels"])).unwrap()
    );

    // Logical metrics sharing a physical table have NULL in the label columns
    // they don't use. Prometheus reads a label a series doesn't carry as the
    // empty string, so `demo_metrics` and `demo_metrics_with_nanos` — neither of
    // which has a `host` label — match both of these.
    //
    // `.%2B` is `.+`; a bare `+` decodes to a space in a query string. Grafana
    // encodes it the same way.
    let res = client
        .get("/v1/prometheus/api/v1/label/__name__/values?match[]={__name__=~\".%2B\", host=\"\"}&start=0&end=600")
        .send()
        .await;
    assert_eq!(res.status(), StatusCode::OK);
    let prom_resp = res.json::<PrometheusJsonResponse>().await;
    assert_eq!(
        prom_resp.data,
        serde_json::from_value::<PrometheusResponse>(json!([
            "demo_metrics",
            "demo_metrics_with_nanos",
        ]))
        .unwrap()
    );

    let res = client
        .get("/v1/prometheus/api/v1/label/__name__/values?match[]={__name__=~\".%2B\", host!=\"host1\"}&start=0&end=600")
        .send()
        .await;
    assert_eq!(res.status(), StatusCode::OK);
    let prom_resp = res.json::<PrometheusJsonResponse>().await;
    assert_eq!(
        prom_resp.data,
        serde_json::from_value::<PrometheusResponse>(json!([
            "demo",
            "demo_metrics",
            "demo_metrics_with_nanos",
            "multi_labels",
        ]))
        .unwrap()
    );

    // A pre-epoch RFC3339 bound is a valid range, not a panic.
    let res = client
        .get("/v1/prometheus/api/v1/label/__name__/values?match[]={host=\"host1\"}&start=1969-12-31T23:59:59Z&end=600")
        .send()
        .await;
    assert_eq!(res.status(), StatusCode::OK);
    let prom_resp = res.json::<PrometheusJsonResponse>().await;
    assert_eq!(
        prom_resp.data,
        serde_json::from_value::<PrometheusResponse>(json!(["demo", "multi_labels"])).unwrap()
    );

    // buildinfo
    let res = client
        .get("/v1/prometheus/api/v1/status/buildinfo")
        .send()
        .await;
    assert_eq!(res.status(), StatusCode::OK);
    let body = serde_json::from_str::<PrometheusJsonResponse>(&res.text().await).unwrap();
    assert_eq!(body.status, "success");

    // parse_query
    let res = client
        .get("/v1/prometheus/api/v1/parse_query?query=http_requests")
        .send()
        .await;
    assert_eq!(res.status(), StatusCode::OK);
    let data = res.text().await;
    // we don't have deserialization for ast so we keep test simple and compare
    //  the json output directly.
    // the correctness should be covered by parser. In this test we only check
    //  response format.
    let expected = "{\"status\":\"success\",\"data\":{\"type\":\"vectorSelector\",\"name\":\"http_requests\",\"matchers\":[],\"offset\":0,\"startOrEnd\":null,\"timestamp\":null}}";
    assert_eq!(expected, data);

    let res = client
        .get("/v1/prometheus/api/v1/parse_query?query=not http_requests")
        .send()
        .await;
    assert_eq!(res.status(), StatusCode::BAD_REQUEST);
    let data = res.text().await;
    let expected = "{\"status\":\"error\",\"error\":\"invalid promql query\",\"errorType\":\"InvalidArguments\"}";
    assert_eq!(expected, data);

    // range_query with __name__ not-equal matcher
    let res = client
        .post("/v1/prometheus/api/v1/query_range?query=count by(__name__)({__name__=~'demo.*'})&start=1&end=100&step=5")
        .header("Content-Type", "application/x-www-form-urlencoded")
        .send()
        .await;
    assert_eq!(res.status(), StatusCode::OK);
    let data = res.text().await;
    assert!(
        data.contains("{\"__name__\":\"demo_metrics\"}")
            && data.contains("{\"__name__\":\"demo\"}")
    );

    let res = client
        .post("/v1/prometheus/api/v1/query_range?query=count by(__name__)({__name__=~'demo_metrics'})&start=1&end=100&step=5")
        .header("Content-Type", "application/x-www-form-urlencoded")
        .send()
        .await;
    assert_eq!(res.status(), StatusCode::OK);
    let data = res.text().await;
    assert!(
        data.contains("{\"__name__\":\"demo_metrics\"}")
            && !data.contains("{\"__name__\":\"demo\"}")
    );

    guard.remove_all().await;
}

/// A tiny compressed body must not be able to demand an unbounded decoded
/// allocation on the Prometheus remote-storage endpoints. The five-byte raw
/// Snappy varint (`ff ff ff ff 0f`) declares a ~4 GiB decoded length and must
/// be rejected by the decoded-size cap.
pub async fn test_prom_remote_compression_bomb_rejected(store_type: StorageType) {
    common_telemetry::init_default_ut_logging();
    let (app, mut guard) = setup_test_prom_app_with_frontend(store_type, "prom_remote_bomb").await;
    let client = TestClient::new(app).await;

    // Remote read with the five-byte varint bomb.
    let res = client
        .post("/v1/prometheus/read")
        .body(Vec::from([0xffu8, 0xff, 0xff, 0xff, 0x0f]))
        .send()
        .await;
    assert_eq!(res.status(), StatusCode::BAD_REQUEST);

    // Remote write v1 with the same bomb, via both codecs (exercising the
    // fallback: the zstd attempt fails on malformed input and the snappy
    // fallback must reject the declared size).
    for encoding in ["snappy", "zstd"] {
        let res = client
            .post("/v1/prometheus/write")
            .header("Content-Encoding", encoding)
            .body(Vec::from([0xffu8, 0xff, 0xff, 0xff, 0x0f]))
            .send()
            .await;
        assert_eq!(
            res.status(),
            StatusCode::BAD_REQUEST,
            "bomb with Content-Encoding {encoding} must be rejected"
        );
    }

    // The server must still serve valid requests afterwards.
    let write_request = WriteRequest {
        timeseries: prom_store::mock_timeseries(),
        ..Default::default()
    };
    let compressed = prom_store::snappy_compress(&write_request.encode_to_vec()).unwrap();
    let res = client
        .post("/v1/prometheus/write")
        .header("Content-Encoding", "snappy")
        .body(compressed)
        .send()
        .await;
    assert_eq!(res.status(), StatusCode::NO_CONTENT);

    guard.remove_all().await;
}

/// The decoded (not encoded) size of a Prometheus remote write body must be
/// charged against the aggregate request-memory quota.
pub async fn test_prom_remote_write_decoded_body_charged(store_type: StorageType) {
    common_telemetry::init_default_ut_logging();
    // 4 KiB aggregate quota with fail-fast policy.
    let memory_limiter = ServerMemoryLimiter::new(4096, OnExhaustedPolicy::Fail);
    let (app, mut guard) = setup_test_prom_app_with_frontend_and_memory_limiter(
        store_type,
        "prom_remote_write_quota",
        Some(memory_limiter),
    )
    .await;
    let client = TestClient::new(app).await;

    // A valid write request whose decoded protobuf clearly exceeds the quota
    // while its Snappy wire body stays far below it.
    let write_request = WriteRequest {
        timeseries: vec![TimeSeries {
            labels: vec![
                Label {
                    name: "__name__".to_string(),
                    value: "quota_metric".to_string(),
                },
                Label {
                    name: "payload".to_string(),
                    // ~8 KiB decoded; compresses to a few hundred bytes.
                    value: "p".repeat(8 * 1024),
                },
            ],
            samples: vec![Sample {
                value: 1.0,
                timestamp: 1000,
            }],
            ..Default::default()
        }],
        ..Default::default()
    };
    let compressed = prom_store::snappy_compress(&write_request.encode_to_vec()).unwrap();
    assert!(
        compressed.len() < 2048,
        "wire body must stay under the quota"
    );

    let res = client
        .post("/v1/prometheus/write")
        .header("Content-Encoding", "snappy")
        .body(compressed)
        .send()
        .await;
    let status = res.status();
    let body = res.text().await;
    assert_eq!(
        status,
        StatusCode::TOO_MANY_REQUESTS,
        "decoded body larger than the aggregate quota must be rejected, got body: {body}"
    );

    guard.remove_all().await;
}

/// Decompressed ingestion bodies (routes using `RequestDecompressionLayer`)
/// must be charged against the aggregate request-memory quota as they are
/// decoded, not only their compressed wire size.
pub async fn test_influxdb_write_decoded_body_charged(store_type: StorageType) {
    common_telemetry::init_default_ut_logging();
    // 4 KiB aggregate quota with fail-fast policy.
    let memory_limiter = ServerMemoryLimiter::new(4096, OnExhaustedPolicy::Fail);
    let http_opts = servers::http::HttpOptions {
        addr: format!("127.0.0.1:{}", common_test_util::ports::get_port()),
        ..Default::default()
    };
    let (app, mut guard) = setup_test_http_app_with_frontend_and_custom_options(
        store_type,
        "test_influxdb_decoded_quota",
        None,
        Some(http_opts),
        Some(memory_limiter),
    )
    .await;
    let client = TestClient::new(app).await;

    // A gzip member expanding to ~8 KiB of line protocol from a tiny wire body.
    let lines: Vec<String> = (0..200)
        .map(|i| format!("decoded_quota,host=h{} v=1.0,ts={}", i % 20, 1700000000 + i))
        .collect();
    let decoded = lines.join("\n");
    assert!(decoded.len() > 4096);
    let compressed = zstd::stream::encode_all(decoded.as_bytes(), 3).unwrap();
    assert!(
        compressed.len() < 2048,
        "wire body must stay under the quota"
    );

    // Compressed write whose decoded body exceeds the quota: rejected while
    // streaming (the extractor surfaces the aborted body as 400).
    let res = client
        .post("/v1/influxdb/write?db=public")
        .header("Content-Type", "text/plain")
        .header("Content-Encoding", "zstd")
        .body(compressed)
        .send()
        .await;
    assert_eq!(
        res.status(),
        StatusCode::TOO_MANY_REQUESTS,
        "decoded body larger than the aggregate quota must be rejected with 429"
    );

    // The server still serves a small compressed write within the quota.
    let small = "decoded_quota,host=ok v=1.0,ts=1700000000";
    let compressed_small = zstd::stream::encode_all(small.as_bytes(), 3).unwrap();
    let res = client
        .post("/v1/influxdb/write?db=public")
        .header("Content-Type", "text/plain")
        .header("Content-Encoding", "zstd")
        .body(compressed_small)
        .send()
        .await;
    assert_eq!(
        res.status(),
        StatusCode::NO_CONTENT,
        "small compressed write must succeed, got: {}",
        res.text().await
    );

    guard.remove_all().await;
}

/// PromQL must behave identically regardless of the physical metric table's
/// time index unit: the same samples are remote-written into physical tables
/// pre-created with second/micro/nano time indexes (plus a millisecond
/// baseline), and every PromQL response must match the baseline exactly.
/// Regression test for <https://github.com/GreptimeTeam/greptimedb/issues/9231>.
pub async fn test_promql_over_non_millisecond_physical_tables(store_type: StorageType) {
    common_telemetry::init_default_ut_logging();
    let (app, mut guard) =
        setup_test_prom_app_with_frontend(store_type, "promql_non_ms_units").await;
    let client = TestClient::new(app).await;

    let units = [
        ("ms", "timestamp(3)"),
        ("second", "timestamp(0)"),
        ("micro", "timestamp(6)"),
        ("nano", "timestamp(9)"),
    ];

    for (suffix, ts_type) in units {
        let db = format!("promql_units_{suffix}");
        let res = client
            .get(&format!("/v1/sql?db=public&sql=create database {db}"))
            .send()
            .await;
        assert_eq!(res.status(), StatusCode::OK, "create database {db}");

        let res = client
            .get(&format!(
                "/v1/sql?db={db}&sql=CREATE TABLE greptime_physical_table \
                 (greptime_timestamp {ts_type} NOT NULL, greptime_value DOUBLE NULL, \
                 TIME INDEX (greptime_timestamp)) \
                 ENGINE = metric WITH ('physical_metric_table' = 'true')"
            ))
            .send()
            .await;
        assert_eq!(
            res.status(),
            StatusCode::OK,
            "create physical table with {ts_type} in {db}"
        );

        // unit_gauge{job="demo"} = 1.0 @ 1000ms, 2.0 @ 2000ms
        let write_request = WriteRequest {
            timeseries: vec![TimeSeries {
                labels: vec![
                    Label {
                        name: prom_store::METRIC_NAME_LABEL.to_string(),
                        value: "unit_gauge".to_string(),
                    },
                    Label {
                        name: "job".to_string(),
                        value: "demo".to_string(),
                    },
                ],
                samples: vec![
                    Sample {
                        value: 1.0,
                        timestamp: 1000,
                    },
                    Sample {
                        value: 2.0,
                        timestamp: 2000,
                    },
                ],
                ..Default::default()
            }],
            ..Default::default()
        };
        let compressed = prom_store::snappy_compress(&write_request.encode_to_vec()).unwrap();
        let write_url = format!("/v1/prometheus/write?db={db}");
        let res = client
            .post(write_url.as_str())
            .header("Content-Encoding", "snappy")
            .body(compressed)
            .send()
            .await;
        assert_eq!(
            res.status(),
            StatusCode::NO_CONTENT,
            "remote write into {db}"
        );
    }

    let query_paths = [
        "query?query=unit_gauge&time=2",
        "query_range?query=unit_gauge&start=0&end=5&step=1",
        "query?query=avg_over_time(unit_gauge[1m])&time=2",
        "query?query=rate(unit_gauge[1m])&time=2",
        "query?query=unit_gauge[1m]&time=2",
    ];
    for path in query_paths {
        let mut baseline: Option<(String, PrometheusResponse)> = None;
        for (suffix, _) in units {
            let db = format!("promql_units_{suffix}");
            let res = client
                .get(&format!("/v1/prometheus/api/v1/{path}&db={db}"))
                .send()
                .await;
            assert_eq!(res.status(), StatusCode::OK, "promql `{path}` on {db}");
            let body = res.json::<PrometheusJsonResponse>().await;
            assert_eq!(body.status, "success", "promql `{path}` on {db}");
            match &baseline {
                None => baseline = Some((suffix.to_string(), body.data)),
                Some((baseline_suffix, baseline_data)) => {
                    assert_eq!(
                        &body.data, baseline_data,
                        "promql `{path}` on {db} differs from the {baseline_suffix} baseline"
                    );
                }
            }
        }
    }

    // Pin the baseline responses so the cross-unit equality above cannot pass
    // vacuously on wrong data: the samples are 1.0@1s and 2.0@2s, and
    // `rate(unit_gauge[1m])@2s` follows Prometheus's extrapolated rate:
    // Δv=1 over a 1s sampled interval extrapolated to 1.5s, divided by the
    // 60s window -> 1.5/60 = 0.025 per second.
    let res = client
        .get("/v1/prometheus/api/v1/query?db=promql_units_ms&query=unit_gauge&time=2")
        .send()
        .await;
    assert_eq!(res.status(), StatusCode::OK);
    let body = res.json::<PrometheusJsonResponse>().await;
    assert_eq!(
        body.data,
        serde_json::from_value::<PrometheusResponse>(json!({
            "resultType": "vector",
            "result": [{
                "metric": {"__name__": "unit_gauge", "job": "demo"},
                "value": [2.0, "2.0"]
            }]
        }))
        .unwrap()
    );

    let res = client
        .get("/v1/prometheus/api/v1/query_range?db=promql_units_ms&query=unit_gauge&start=0&end=5&step=1")
        .send()
        .await;
    assert_eq!(res.status(), StatusCode::OK);
    let body = res.json::<PrometheusJsonResponse>().await;
    assert_eq!(
        body.data,
        serde_json::from_value::<PrometheusResponse>(json!({
            "resultType": "matrix",
            "result": [{
                "metric": {"__name__": "unit_gauge", "job": "demo"},
                "values": [
                    [1.0, "1.0"], [2.0, "2.0"], [3.0, "2.0"], [4.0, "2.0"], [5.0, "2.0"]
                ]
            }]
        }))
        .unwrap()
    );

    let res = client
        .get("/v1/prometheus/api/v1/query?db=promql_units_ms&query=unit_gauge[1m]&time=2")
        .send()
        .await;
    assert_eq!(res.status(), StatusCode::OK);
    let body = res.json::<PrometheusJsonResponse>().await;
    assert_eq!(
        body.data,
        serde_json::from_value::<PrometheusResponse>(json!({
            "resultType": "matrix",
            "result": [{
                "metric": {"__name__": "unit_gauge", "job": "demo"},
                "values": [[1.0, "1.0"], [2.0, "2.0"]]
            }]
        }))
        .unwrap()
    );

    let res = client
        .get("/v1/prometheus/api/v1/query?db=promql_units_ms&query=avg_over_time(unit_gauge[1m])&time=2")
        .send()
        .await;
    assert_eq!(res.status(), StatusCode::OK);
    let body = res.json::<PrometheusJsonResponse>().await;
    assert_eq!(
        body.data,
        serde_json::from_value::<PrometheusResponse>(json!({
            "resultType": "vector",
            "result": [{
                "metric": {"__name__": "unit_gauge", "job": "demo"},
                "value": [2.0, "1.5"]
            }]
        }))
        .unwrap()
    );

    let res = client
        .get("/v1/prometheus/api/v1/query?db=promql_units_ms&query=rate(unit_gauge[1m])&time=2")
        .send()
        .await;
    assert_eq!(res.status(), StatusCode::OK);
    let body = res.json::<PrometheusJsonResponse>().await;
    let rate = match body.data {
        PrometheusResponse::PromData(data) => match data.result {
            PromQueryResult::Vector(v) => v[0].value.as_ref().unwrap().1.clone(),
            other => panic!("expected vector, got {other:?}"),
        },
        other => panic!("expected prom data, got {other:?}"),
    };
    assert_eq!(rate, "0.025");

    guard.remove_all().await;
}

pub async fn test_metrics_api(store_type: StorageType) {
    common_telemetry::init_default_ut_logging();
    let (app, mut guard) = setup_test_http_app(store_type, "metrics_api").await;
    let client = TestClient::new(app).await;

    // Send a sql
    let res = client
        .get("/v1/sql?sql=select * from numbers limit 10")
        .send()
        .await;
    assert_eq!(res.status(), StatusCode::OK);

    // Call metrics api
    let res = client.get("/metrics").send().await;
    assert_eq!(res.status(), StatusCode::OK);
    let body = res.text().await;
    // Comment in the metrics text.
    assert!(body.contains("# HELP"));
    guard.remove_all().await;
}

pub async fn test_splunk_health(store_type: StorageType) {
    common_telemetry::init_default_ut_logging();
    let (app, mut guard) =
        setup_test_http_app_with_frontend(store_type, "test_splunk_health").await;
    let client = TestClient::new(app).await;

    // The HEC health endpoint returns 200 with the HEC health body.
    let res = client
        .get("/v1/splunk/services/collector/health")
        .send()
        .await;
    assert_eq!(StatusCode::OK, res.status());
    let json: serde_json::Value = serde_json::from_str(&res.text().await).unwrap();
    assert_eq!(json["text"], "HEC is healthy");
    assert_eq!(json["code"], 17);

    // The versioned alias `/health/1.0` serves the same handler.
    let res = client
        .get("/v1/splunk/services/collector/health/1.0")
        .send()
        .await;
    assert_eq!(StatusCode::OK, res.status());
    let json: serde_json::Value = serde_json::from_str(&res.text().await).unwrap();
    assert_eq!(json["text"], "HEC is healthy");
    assert_eq!(json["code"], 17);

    // Query parameters (e.g. `ack`, `token`) are tolerated and ignored rather
    // than rejected
    for path in [
        "/v1/splunk/services/collector/health?ack=true&token=xyz",
        "/v1/splunk/services/collector/health/1.0?ack=true&token=xyz",
    ] {
        let res = client.get(path).send().await;
        assert_eq!(StatusCode::OK, res.status());
    }

    guard.remove_all().await;
}

pub async fn test_splunk_health_is_public(store_type: StorageType) {
    common_telemetry::init_default_ut_logging();

    let user_provider =
        user_provider_from_option("static_user_provider:cmd:greptime_user=greptime_pwd").unwrap();
    let (app, _guard) = setup_test_http_app_with_frontend_and_user_provider(
        store_type,
        "test_splunk_health_is_public",
        Some(user_provider),
    )
    .await;
    let client = TestClient::new(app).await;

    // The health endpoint is registered in `PUBLIC_API_PREFIX`, so it must
    // succeed without credentials even when a user provider is configured.
    let res = client
        .get("/v1/splunk/services/collector/health")
        .send()
        .await;
    assert_eq!(StatusCode::OK, res.status());
}

#[apply(both_deployment_cases)]
async fn test_splunk_skip_wal(distributed: bool) {
    let cases = vec![
        HttpWalCase::new(
            "Splunk event",
            "/v1/splunk/services/collector/event",
            "application/json",
            r#"{"event":"wal test","time":1700000000,"index":"wal_splunk"}"#,
        ),
        HttpWalCase::new(
            "Splunk raw",
            "/v1/splunk/services/collector/raw?index=wal_splunk_raw&time=1700000000",
            "text/plain",
            "wal test",
        ),
    ];
    check_http_skip_wal("splunk", &cases, distributed).await;
}

pub async fn test_splunk_logs(store_type: StorageType) {
    common_telemetry::init_default_ut_logging();

    let user_provider =
        user_provider_from_option("static_user_provider:cmd:greptime_user=greptime_pwd").unwrap();
    let (app, mut guard) = setup_test_http_app_with_frontend_and_user_provider(
        store_type,
        "test_splunk_logs",
        Some(user_provider),
    )
    .await;
    let client = TestClient::new(app).await;

    // Authenticated SQL statement (the user-provider harness requires auth on
    // /v1/sql). Posted as a form so quotes and parentheses survive.
    async fn query(client: &TestClient, sql: &str) -> String {
        let res = client
            .post("/v1/sql")
            .header("Authorization", basic_auth("greptime_user", "greptime_pwd"))
            .form(&[("sql", sql)])
            .send()
            .await;
        let status = res.status();
        let body = res.text().await;
        assert_eq!(status, StatusCode::OK, "query failed: {sql}: {body}");
        // A failing statement still comes back as 200 with an `error` envelope.
        assert!(!body.contains("\"error\""), "query failed: {sql}: {body}");
        body
    }

    // HEC `Authorization: Splunk <user:pass>` + JSON content type.
    let splunk_headers = || {
        vec![
            (
                HeaderName::from_static("authorization"),
                HeaderValue::from_static("Splunk greptime_user:greptime_pwd"),
            ),
            (
                HeaderName::from_static("content-type"),
                HeaderValue::from_static("application/json"),
            ),
        ]
    };
    let event_path = "/v1/splunk/services/collector/event";

    // 1. Ingest a HEC batch (no `index` -> default `splunk_logs` table).
    let body = concat!(
        r#"{"event":"login ok","time":1700000000,"host":"web-01","source":"auth.log","sourcetype":"syslog","fields":{"region":"us-east"}}"#,
        "\n",
        r#"{"event":"login fail","time":1700000001,"host":"web-02","source":"auth.log","sourcetype":"syslog","fields":{"region":"us-west"}}"#,
    );
    let res = send_req(
        &client,
        splunk_headers(),
        event_path,
        body.as_bytes().to_vec(),
        false,
    )
    .await;
    assert_eq!(StatusCode::OK, res.status());
    assert!(res.text().await.contains("\"code\":0"));

    // 2. Rows landed with the right values (proves route + auth + parse + insert,
    //    and that the default table name is `splunk_logs`).
    let rows = get_rows_from_output(
        &query(
            &client,
            "select host, region, event, greptime_timestamp from splunk_logs order by host",
        )
        .await,
    );
    // `time` (epoch seconds) maps to the nanosecond timestamp column.
    assert_eq!(
        rows,
        r#"[["web-01","us-east","login ok",1700000000000000000],["web-02","us-west","login fail",1700000001000000000]]"#
    );

    // 3. host/source/sourcetype + `fields` keys are tags (i.e. primary key).
    let create = query(&client, "show create table splunk_logs").await;
    let pk = create
        .split("PRIMARY KEY")
        .nth(1)
        .expect("splunk_logs should have a PRIMARY KEY");
    for col in ["host", "source", "sourcetype", "region"] {
        assert!(
            pk.contains(col),
            "expected `{col}` in primary key: {create}"
        );
    }
    // host/source/sourcetype lead the primary key (ahead of the `fields` tag `region`),
    let pos = |col: &str| pk.find(col).expect("column missing from primary key");
    assert!(
        pos("host") < pos("source")
            && pos("source") < pos("sourcetype")
            && pos("sourcetype") < pos("region"),
        "expected host/source/sourcetype to lead the primary key: {create}"
    );

    // 4. A brand-new `fields` key on a later write also becomes a tag (dynamic
    //    tag column added to the existing table's primary key).
    let body2 = r#"{"event":"deploy","time":1700000002,"host":"web-03","source":"deploy.log","sourcetype":"syslog","fields":{"datacenter":"dc1"}}"#;
    let res = send_req(
        &client,
        splunk_headers(),
        event_path,
        body2.as_bytes().to_vec(),
        false,
    )
    .await;
    assert_eq!(StatusCode::OK, res.status());

    let create = query(&client, "show create table splunk_logs").await;
    let pk = create.split("PRIMARY KEY").nth(1).unwrap();
    assert!(
        pk.contains("datacenter"),
        "expected dynamically-added `datacenter` in primary key: {create}"
    );

    // 5. An invalid `?table=` override returns HEC code 7 ("incorrect index").
    let res = send_req(
        &client,
        splunk_headers(),
        "/v1/splunk/services/collector/event?table=bad%20name",
        br#"{"event":"x","time":1700000003}"#.to_vec(),
        false,
    )
    .await;
    assert_eq!(StatusCode::BAD_REQUEST, res.status());
    assert!(res.text().await.contains("\"code\":7"));

    // 6. A custom pipeline (via `x-greptime-pipeline-name`) overrides identity and
    //    owns the schema: this one keeps host/event/timestamp and drops source/sourcetype.
    let pipeline_yaml = r#"
transform:
  - field: host
    type: string
    index: tag
  - field: event
    type: string
  - field: greptime_timestamp
    type: time
    index: timestamp
"#;
    let res = client
        .post("/v1/pipelines/splunk_custom")
        .header("Content-Type", "application/x-yaml")
        .header("Authorization", basic_auth("greptime_user", "greptime_pwd"))
        .body(pipeline_yaml)
        .send()
        .await;
    assert_eq!(res.status(), StatusCode::OK, "create pipeline failed");

    let mut headers = splunk_headers();
    headers.push((
        HeaderName::from_static("x-greptime-pipeline-name"),
        HeaderValue::from_static("splunk_custom"),
    ));
    let res = send_req(
        &client,
        headers,
        "/v1/splunk/services/collector/event?table=splunk_custom_tbl",
        br#"{"event":"hi","time":1700000010,"host":"web-09","source":"s","sourcetype":"st"}"#
            .to_vec(),
        false,
    )
    .await;
    assert_eq!(StatusCode::OK, res.status());

    let create = query(&client, "show create table splunk_custom_tbl").await;
    assert!(
        create.contains("host"),
        "custom pipeline kept host: {create}"
    );
    assert!(
        !create.contains("sourcetype"),
        "custom pipeline should have dropped sourcetype (identity would keep it): {create}"
    );

    // 6b. Ingest into a pre-created table with a fulltext index, then flush: the
    // index file is only written on flush, so this is the one path that reads it
    // back. `matches_term` is the predicate the index applier recognises.
    query(
        &client,
        "create table splunk_indexed (greptime_timestamp timestamp(9) time index, \
         \"event\" string fulltext index with(backend='bloom'))",
    )
    .await;
    let res = send_req(
        &client,
        splunk_headers(),
        "/v1/splunk/services/collector/event?table=splunk_indexed",
        br#"{"event":"disk pressure on web-01","time":1700000020}"#.to_vec(),
        false,
    )
    .await;
    assert_eq!(StatusCode::OK, res.status());
    query(&client, "ADMIN FLUSH_TABLE('splunk_indexed')").await;
    let rows = get_rows_from_output(
        &query(
            &client,
            "select \"event\" from splunk_indexed where matches_term(\"event\", 'pressure')",
        )
        .await,
    );
    assert_eq!(rows, r#"[["disk pressure on web-01"]]"#);

    // 7. Auth failures return HEC codes: missing token -> 2 (401), bad token -> 4 (403).
    let res = send_req(
        &client,
        vec![(
            HeaderName::from_static("content-type"),
            HeaderValue::from_static("application/json"),
        )],
        event_path,
        br#"{"event":"x","time":1700000020}"#.to_vec(),
        false,
    )
    .await;
    assert_eq!(StatusCode::UNAUTHORIZED, res.status());
    assert!(res.text().await.contains("\"code\":2"));

    let res = send_req(
        &client,
        vec![
            (
                HeaderName::from_static("authorization"),
                HeaderValue::from_static("Splunk baduser:badpass"),
            ),
            (
                HeaderName::from_static("content-type"),
                HeaderValue::from_static("application/json"),
            ),
        ],
        event_path,
        br#"{"event":"x","time":1700000021}"#.to_vec(),
        false,
    )
    .await;
    assert_eq!(StatusCode::FORBIDDEN, res.status());
    assert!(res.text().await.contains("\"code\":4"));

    guard.remove_all().await;
}

pub async fn test_splunk_raw(store_type: StorageType) {
    common_telemetry::init_default_ut_logging();

    let user_provider =
        user_provider_from_option("static_user_provider:cmd:greptime_user=greptime_pwd").unwrap();
    let (app, mut guard) = setup_test_http_app_with_frontend_and_user_provider(
        store_type,
        "test_splunk_raw",
        Some(user_provider),
    )
    .await;
    let client = TestClient::new(app).await;

    async fn query(client: &TestClient, sql: &str) -> String {
        let res = client
            .get(format!("/v1/sql?sql={sql}").as_str())
            .header("Authorization", basic_auth("greptime_user", "greptime_pwd"))
            .send()
            .await;
        assert_eq!(res.status(), StatusCode::OK, "query failed: {sql}");
        res.text().await
    }

    // HEC `Authorization: Splunk <user:pass>` + plain-text content type (raw bodies).
    let splunk_headers = || {
        vec![
            (
                HeaderName::from_static("authorization"),
                HeaderValue::from_static("Splunk greptime_user:greptime_pwd"),
            ),
            (
                HeaderName::from_static("content-type"),
                HeaderValue::from_static("text/plain"),
            ),
        ]
    };
    let raw_path = "/v1/splunk/services/collector/raw";

    // 1. Explicit `?linebreaker=%0A` ("\n") splits the body into one event per
    //    line, with request-level metadata; `channel` (param AND header) is
    //    accepted and ignored (ack protocol not implemented); `?time=` sets the
    //    timestamp for every event; `index` routes the table. Blank lines are
    //    skipped; indentation inside a line is preserved verbatim.
    let mut headers = splunk_headers();
    headers.push((
        HeaderName::from_static("x-splunk-request-channel"),
        HeaderValue::from_static("FE0ECFAD-13D5-401B-847D-77833BD77131"),
    ));
    let body = "line one\nline two\n\n  indented line";
    let res = send_req(
        &client,
        headers,
        &format!(
            "{raw_path}?channel=FE0ECFAD-13D5-401B-847D-77833BD77131\
             &host=web-01&source=nginx&sourcetype=access&index=raw_main&time=1700000100\
             &linebreaker=%0A"
        ),
        body.as_bytes().to_vec(),
        false,
    )
    .await;
    assert_eq!(StatusCode::OK, res.status());
    assert!(res.text().await.contains("\"code\":0"));

    // 2. Rows landed: `message` holds each line verbatim, metadata columns carry the
    //    query-param values, `?time=` (epoch seconds) became the timestamp.
    let rows = get_rows_from_output(
        &query(
            &client,
            "select host, source, sourcetype, message, greptime_timestamp from raw_main order by message",
        )
        .await,
    );
    assert_eq!(
        rows,
        concat!(
            r#"[["web-01","nginx","access","  indented line",1700000100000000000],"#,
            r#"["web-01","nginx","access","line one",1700000100000000000],"#,
            r#"["web-01","nginx","access","line two",1700000100000000000]]"#
        )
    );

    // 3. host/source/sourcetype are tags (primary key); `message` is not.
    let create = query(&client, "show create table raw_main").await;
    let pk = create
        .split("PRIMARY KEY")
        .nth(1)
        .expect("raw_main should have a PRIMARY KEY");
    for col in ["host", "source", "sourcetype"] {
        assert!(
            pk.contains(col),
            "expected `{col}` in primary key: {create}"
        );
    }
    assert!(
        !pk.contains("message"),
        "`message` must not be a tag: {create}"
    );

    // 4. No query params at all: default table (`splunk_logs`), only timestamp +
    //    `message` columns, ingest-time timestamp.
    let res = send_req(
        &client,
        splunk_headers(),
        raw_path,
        b"Hello World".to_vec(),
        false,
    )
    .await;
    assert_eq!(StatusCode::OK, res.status());
    let rows = get_rows_from_output(&query(&client, "select message from splunk_logs").await);
    assert_eq!(rows, r#"[["Hello World"]]"#);

    // 4b. Without `?linebreaker=`, a multiline body (e.g. a stack trace) is stored
    //     as it is.
    let stack_trace = "java.lang.NullPointerException: boom\n\tat com.example.Foo.bar(Foo.java:42)\n\tat com.example.Main.main(Main.java:7)";
    let res = send_req(
        &client,
        splunk_headers(),
        &format!("{raw_path}?table=raw_multiline"),
        stack_trace.as_bytes().to_vec(),
        false,
    )
    .await;
    assert_eq!(StatusCode::OK, res.status());
    let rows = get_rows_from_output(&query(&client, "select message from raw_multiline").await);
    assert_eq!(
        rows,
        r#"[["java.lang.NullPointerException: boom\n\tat com.example.Foo.bar(Foo.java:42)\n\tat com.example.Main.main(Main.java:7)"]]"#
    );

    // 5. gzip-compressed raw body on the versioned alias (exercises the
    //    decompression layer and the `/raw/1.0` route).
    let res = send_req(
        &client,
        splunk_headers(),
        "/v1/splunk/services/collector/raw/1.0?table=raw_gzip",
        b"compressed line".to_vec(),
        true,
    )
    .await;
    assert_eq!(StatusCode::OK, res.status());
    let rows = get_rows_from_output(&query(&client, "select message from raw_gzip").await);
    assert_eq!(rows, r#"[["compressed line"]]"#);

    // 6. Error paths: empty body -> 5 ("No data"); unparsable `?time=` -> 6;
    //    invalid `?table=` -> 7 ("incorrect index").
    let res = send_req(
        &client,
        splunk_headers(),
        raw_path,
        b"  \n ".to_vec(),
        false,
    )
    .await;
    assert_eq!(StatusCode::BAD_REQUEST, res.status());
    assert!(res.text().await.contains("\"code\":5"));

    let res = send_req(
        &client,
        splunk_headers(),
        &format!("{raw_path}?time=not-a-time"),
        b"x".to_vec(),
        false,
    )
    .await;
    assert_eq!(StatusCode::BAD_REQUEST, res.status());
    assert!(res.text().await.contains("\"code\":6"));

    let res = send_req(
        &client,
        splunk_headers(),
        &format!("{raw_path}?table=bad%20name"),
        b"x".to_vec(),
        false,
    )
    .await;
    assert_eq!(StatusCode::BAD_REQUEST, res.status());
    assert!(res.text().await.contains("\"code\":7"));

    // 7. Replay of a real Vector `splunk_hec_logs` (endpoint_target = "raw") request,
    //    path and headers verbatim from a wire capture (body trimmed):
    let mut headers = splunk_headers();
    headers.push((
        HeaderName::from_static("x-splunk-request-channel"),
        HeaderValue::from_static("b408271e-51af-43c1-a99f-9c21f78df0cf"),
    ));
    let res = send_req(
        &client,
        headers,
        "/v1/splunk/services/collector/raw?source=vector%2Dsrc&sourcetype=vector%5Fdemo&index=vector_raw&host=localhost",
        b"245.158.191.1 - AnthraX [13/Jul/2026:05:10:26 +0000] \"GET /wp-admin HTTP/1.0\" 300 17922".to_vec(),
        false,
    )
    .await;
    assert_eq!(StatusCode::OK, res.status());
    let rows = get_rows_from_output(
        &query(
            &client,
            "select host, source, sourcetype, message from vector_raw",
        )
        .await,
    );
    // the percent-encoded params (`vector%2Dsrc` etc.) decode to the plain values.
    assert_eq!(
        rows,
        r#"[["localhost","vector-src","vector_demo","245.158.191.1 - AnthraX [13/Jul/2026:05:10:26 +0000] \"GET /wp-admin HTTP/1.0\" 300 17922"]]"#
    );

    // 8. An unknown `Content-Encoding` passes through the decompression layer
    //    still compressed (`pass_through_unaccepted(true)`); the handler must reject
    //    it (code 6) instead of ingesting compressed bytes. `identity` is fine.
    //    (Known-but-broken encodings, e.g. `zstd` over gzip bytes, already fail in
    //    the layer itself.)
    //    Invalid UTF-8 must also be rejected with code 6, not lossily replaced.
    let mut headers = splunk_headers();
    headers.push((
        HeaderName::from_static("content-encoding"),
        HeaderValue::from_static("snappy"),
    ));
    let res = send_req(
        &client,
        headers,
        &format!("{raw_path}?table=raw_encoding"),
        compress_vec_with_gzip(b"still compressed".to_vec()),
        false,
    )
    .await;
    assert_eq!(StatusCode::BAD_REQUEST, res.status());
    assert!(res.text().await.contains("\"code\":6"));

    let mut headers = splunk_headers();
    headers.push((
        HeaderName::from_static("content-encoding"),
        HeaderValue::from_static("identity"),
    ));
    let res = send_req(
        &client,
        headers,
        &format!("{raw_path}?table=raw_encoding"),
        b"identity line".to_vec(),
        false,
    )
    .await;
    assert_eq!(StatusCode::OK, res.status());
    let rows = get_rows_from_output(&query(&client, "select message from raw_encoding").await);
    assert_eq!(rows, r#"[["identity line"]]"#);

    let res = send_req(
        &client,
        splunk_headers(),
        &format!("{raw_path}?table=raw_bad_utf8"),
        vec![b'h', b'i', 0xff, 0xfe],
        false,
    )
    .await;
    assert_eq!(StatusCode::BAD_REQUEST, res.status());
    assert!(res.text().await.contains("\"code\":6"));

    guard.remove_all().await;
}

pub async fn test_health_api(store_type: StorageType) {
    common_telemetry::init_default_ut_logging();
    let (app, _guard) = setup_test_http_app_with_frontend(store_type, "health_api").await;
    let client = TestClient::new(app).await;

    async fn health_api(client: &TestClient, endpoint: &str) {
        // we can call health api with both `GET` and `POST` method.
        let res_post = client.post(endpoint).send().await;
        assert_eq!(res_post.status(), StatusCode::OK);
        let res_get = client.get(endpoint).send().await;
        assert_eq!(res_get.status(), StatusCode::OK);

        // both `GET` and `POST` method return same result
        let body_text = res_post.text().await;
        assert_eq!(body_text, res_get.text().await);

        // currently health api simply returns an empty json `{}`, which can be deserialized to an empty `HealthResponse`
        assert_eq!(body_text, "{}");

        let body = serde_json::from_str::<HealthResponse>(&body_text).unwrap();
        assert_eq!(body, HealthResponse {});
    }

    health_api(&client, "/health").await;
    health_api(&client, "/ready").await;
}

pub async fn test_status_api(store_type: StorageType) {
    common_telemetry::init_default_ut_logging();
    let (app, _guard) = setup_test_http_app_with_frontend(store_type, "status_api").await;
    let client = TestClient::new(app).await;

    let res_get = client.get("/status").send().await;
    assert_eq!(res_get.status(), StatusCode::OK);

    let res_body = res_get.text().await;
    assert!(res_body.contains("\"commit\":"));
    assert!(res_body.contains("\"branch\":"));
    assert!(res_body.contains("\"rustc_version\":"));
    assert!(res_body.contains("\"hostname\":"));
    assert!(res_body.contains("\"version\":"));
}

pub async fn test_config_api(store_type: StorageType) {
    common_telemetry::init_default_ut_logging();
    let (app, _guard) = setup_test_http_app_with_frontend(store_type, "config_api").await;
    let client = TestClient::new(app).await;

    let res_get = client.get("/config").send().await;
    assert_eq!(res_get.status(), StatusCode::OK);

    let storage = if store_type != StorageType::File {
        format!(
            r#"[storage]
probe_on_startup = false
type = "{}"
providers = []

[storage.http_client]
pool_max_idle_per_host = 1024
connect_timeout = "30s"
timeout = "30s"
pool_idle_timeout = "1m 30s"
skip_ssl_validation = false"#,
            store_type
        )
    } else {
        format!(
            r#"[storage]
probe_on_startup = false
type = "{}"
providers = []"#,
            store_type
        )
    };

    let expected_toml_str = format!(
        r#"
enable_telemetry = true
auto_create_table = true
auto_create_physical_table_timestamp_unit = "Millisecond"
max_in_flight_write_bytes = "0KiB"
write_bytes_exhausted_policy = "wait"
init_regions_in_background = false
init_regions_parallelism = 16
max_concurrent_queries = 0
concurrent_query_limiter_timeout = "100ms"
heartbeat_env_vars = []

[http]
addr = "127.0.0.1:4000"
timeout = "0s"
body_limit = "64MiB"
cors_allowed_origins = []
enable_cors = true
enable_api_server = false
api_server_addr = "127.0.0.1:4006"

[http.tls]
mode = "disable"
cert_path = ""
key_path = ""
ca_cert_path = ""
watch = false

[grpc]
bind_addr = "127.0.0.1:4001"
server_addr = "127.0.0.1:4001"
max_recv_message_size = "512MiB"
max_send_message_size = "512MiB"
flight_compression = "arrow_ipc"
runtime_size = 8
http2_keep_alive_interval = "10s"
http2_keep_alive_timeout = "3s"
enable_cors = false
cors_allowed_origins = []

[grpc.tls]
mode = "disable"
cert_path = ""
key_path = ""
ca_cert_path = ""
watch = false

[mysql]
enable = true
addr = "127.0.0.1:4002"
keep_alive = "0s"
prepared_stmt_cache_size = 10000

[mysql.tls]
mode = "disable"
cert_path = ""
key_path = ""
ca_cert_path = ""
watch = false

[postgres]
enable = true
addr = "127.0.0.1:4003"
keep_alive = "0s"
max_copy_in_payload = "64MiB"

[postgres.tls]
mode = "disable"
cert_path = ""
key_path = ""
ca_cert_path = ""
watch = false

[opentsdb]
enable = true

[influxdb]
enable = true
default_merge_mode = "last_non_null"

[pending_rows_batcher]
protocols = []
pending_rows_flush_interval = "0s"
max_batch_rows = 100000
max_concurrent_flushes = 256
worker_channel_capacity = 65536
max_inflight_requests = 3000
flow_notification_queue_capacity = 1024

[jaeger]
enable = true

[otlp]
enable = true
trace_ingest_chunk_size = 512
experimental_enable_resource_info = true
store_exemplars = false

[prom_store]
enable = true
with_metric_engine = true
prom_validation_mode = "strict"
store_exemplars = false
pending_rows_flush_interval = "0s"
max_batch_rows = 100000
max_concurrent_flushes = 256
worker_channel_capacity = 65536
max_inflight_requests = 3000
flow_notification_queue_capacity = 1024

[wal]
provider = "raft_engine"
file_size = "128MiB"
purge_threshold = "1GiB"
purge_interval = "1m"
read_batch_size = 128
sync_write = false
enable_log_recycle = true
prefill_log_files = false

{storage}

[metadata_store]
file_size = "64MiB"
purge_threshold = "256MiB"
purge_interval = "1m"

[procedure]
max_retry_times = 3
retry_delay = "500ms"
max_running_procedures = 128

[flow]

[flow.batching_mode]
query_timeout = "10m"
slow_query_threshold = "1m"
experimental_min_refresh_duration = "5s"
grpc_conn_timeout = "5s"
experimental_flight_do_get_timeout = "10s"
experimental_grpc_max_retries = 3
experimental_frontend_scan_timeout = "30s"
experimental_max_filter_num_per_query = 20
experimental_time_window_merge_threshold = 3
experimental_enable_incremental_read = false
read_preference = "Leader"

[logging]
max_log_files = 720
max_log_dir_size = "0KiB"
append_stdout = true
enable_file_logging = true
enable_otlp_tracing = false
enable_per_region_metrics = false

[[region_engine]]

[region_engine.mito]
worker_channel_size = 128
worker_request_batch_size = 64
manifest_checkpoint_distance = 10
compress_manifest = false
experimental_series_index_maintenance_interval = "30m"
experimental_series_index_cache_size = "0KiB"
experimental_series_index_coverage_bucket = "6h"
experimental_compaction_memory_limit = "unlimited"
experimental_compaction_on_exhausted = "wait"
experimental_compaction_output_parallelism = 1
auto_flush_interval = "10m"
default_region_write_buffer_size = "0KiB"
write_cache_path = ""
write_cache_size = "5GiB"
preload_index_cache = true
index_cache_percent = 20
enable_refill_cache_on_read = true
ingested_file_preload_concurrency = 16
ingested_file_preload_max_bandwidth = "0KiB"
manifest_cache_size = "256MiB"
sst_write_buffer_size = "8MiB"
max_concurrent_scan_files = 384
allow_stale_entries = false
scan_memory_limit = "30%"
scan_memory_mode = "basic"
scan_memory_on_exhausted = "fail"
min_compaction_interval = "0s"
schedule_compaction_after_edit = true
default_flat_format = true
experimental_metadata_aggr = true

[region_engine.mito.index]
aux_path = ""
staging_size = "2GiB"
staging_ttl = "7days"
build_mode = "sync"
write_buffer_size = "8MiB"
content_cache_page_size = "64KiB"

[region_engine.mito.inverted_index]
create_on_flush = "auto"
create_on_compaction = "auto"
apply_on_query = "auto"
mem_threshold_on_create = "auto"

[region_engine.mito.fulltext_index]
create_on_flush = "auto"
create_on_compaction = "auto"
apply_on_query = "auto"
mem_threshold_on_create = "auto"
compress = true

[region_engine.mito.bloom_filter_index]
create_on_flush = "auto"
create_on_compaction = "auto"
apply_on_query = "auto"
mem_threshold_on_create = "auto"

[region_engine.mito.gc]
enable = false
lingering_time = "1h"
unknown_file_lingering_time = "1day"
max_concurrent_lister_per_gc_job = 32
max_concurrent_gc_job = 4

[[region_engine]]

[region_engine.file]

[tracing]

[slow_query]
enable = true
record_type = "system_table"
threshold = "1s"
sample_ratio = 1.0
ttl = "2months 29days 2h 52m 48s"

[query]
parallelism = 0
allow_query_fallback = false
experimental_enable_factorized_join_agg = false
experimental_spill_mode = "default"
experimental_spill_max_temp_directory_size = "1GiB"
experimental_spill_compression = "uncompressed"
experimental_memory_pool_policy = "greedy"
experimental_native_promql = false
experimental_slice_agg_cache = false
experimental_slice_agg_cache_idle_timeout = "1h"
remote_allowed_hosts = []
allow_server_credentials = true

[memory]
enable_heap_profiling = true

[pipeline]
cache_ttl = "10s"
allow_vrl_host_access = false
ignore_errors = false

[event_recorder]
ttl = "2months 29days 2h 52m 48s"

[promql_rollup_cache]
enable = false
tail = "5m"
ttl = "30m"
"#,
    )
    .trim()
    .to_string();
    let body_text = drop_lines_with_inconsistent_results(res_get.text().await);
    similar_asserts::assert_eq!(expected_toml_str, body_text);
}

fn drop_lines_with_inconsistent_results(input: String) -> String {
    let inconsistent_results = [
        "dir =",
        "log_format =",
        "data_home =",
        "bucket =",
        "root =",
        "endpoint =",
        "region =",
        "enable_virtual_host_style =",
        "disable_ec2_metadata =",
        "cache_path =",
        "cache_capacity =",
        "trace_aux_cache_size =",
        "max_bytes =",
        "memory_pool_size =",
        "sas_token =",
        "scope =",
        "num_workers =",
        "scan_parallelism =",
        "global_write_buffer_size =",
        "global_write_buffer_reject_size =",
        "sst_meta_cache_size =",
        "vector_cache_size =",
        "page_cache_size =",
        "selector_result_cache_size =",
        "range_result_cache_size =",
        "experimental_slice_agg_cache_size =",
        "prefilter_result_cache_size =",
        "metadata_cache_size =",
        "content_cache_size =",
        "result_cache_size =",
        "name =",
        "recovery_parallelism =",
        "max_background_index_builds =",
        "max_background_flushes =",
        "max_background_compactions =",
        "max_background_purges =",
        "enable_read_cache =",
        "max_total_body_memory =",
        "max_total_message_memory =",
    ];

    input
        .lines()
        .filter(|line| {
            // ignores
            let line = line.trim();
            for prefix in inconsistent_results {
                if line.starts_with(prefix) {
                    return false;
                }
            }
            true
        })
        .collect::<Vec<&str>>()
        .join(
            "
",
        )
}

pub async fn test_dynamic_tracer_toggle(store_type: StorageType) {
    common_telemetry::init_default_ut_logging();

    let (app, mut guard) = setup_test_http_app(store_type, "test_dynamic_tracer_toggle").await;
    let client = TestClient::new(app).await;

    let disable_resp = client
        .post("/debug/enable_trace")
        .body("false")
        .send()
        .await;
    assert_eq!(disable_resp.status(), StatusCode::OK);
    assert_eq!(disable_resp.text().await, "trace disabled");

    let enable_resp = client.post("/debug/enable_trace").body("true").send().await;
    assert_eq!(enable_resp.status(), StatusCode::OK);
    assert_eq!(enable_resp.text().await, "trace enabled");

    let cleanup_resp = client
        .post("/debug/enable_trace")
        .body("false")
        .send()
        .await;
    assert_eq!(cleanup_resp.status(), StatusCode::OK);
    assert_eq!(cleanup_resp.text().await, "trace disabled");

    guard.remove_all().await;
}

#[cfg(feature = "dashboard")]
pub async fn test_dashboard_path(store_type: StorageType) {
    common_telemetry::init_default_ut_logging();
    let (app, _guard) = setup_test_http_app_with_frontend(store_type, "dashboard_path").await;
    let client = TestClient::new(app).await;

    let res_get = client.get("/dashboard").send().await;
    assert_eq!(res_get.status(), StatusCode::PERMANENT_REDIRECT);
    let res_post = client.post("/dashboard/").send().await;
    assert_eq!(res_post.status(), StatusCode::OK);
    let res_get = client.get("/dashboard/").send().await;
    assert_eq!(res_get.status(), StatusCode::OK);

    // both `GET` and `POST` method return same result
    let body_text = res_post.text().await;
    assert_eq!(body_text, res_get.text().await);
}

#[cfg(not(feature = "dashboard"))]
pub async fn test_dashboard_path(_: StorageType) {}

#[cfg(feature = "dashboard")]
pub async fn test_dashboard_api(store_type: StorageType) {
    common_telemetry::init_default_ut_logging();
    let (app, mut guard) = setup_test_http_app_with_frontend(store_type, "dashboard_api").await;
    let client = TestClient::new(app).await;

    // 1. List dashboards - should be empty initially
    let res = client.get("/v1/dashboards").send().await;
    assert_eq!(res.status(), StatusCode::OK);
    let body: Value = res.json().await;
    let dashboards = body.get("dashboards").unwrap().as_array().unwrap();
    assert!(dashboards.is_empty());

    // 2. Save a dashboard
    let dashboard_definition = r#"{"title": "My Dashboard", "panels": []}"#;
    let res = client
        .post("/v1/dashboards/test_dashboard")
        .body(dashboard_definition)
        .send()
        .await;
    assert_eq!(res.status(), StatusCode::OK);
    let body: Value = res.json().await;
    let dashboards = body.get("dashboards").unwrap().as_array().unwrap();
    assert_eq!(dashboards.len(), 1);
    assert_eq!(dashboards[0].get("name").unwrap(), "test_dashboard");

    // 3. Save another dashboard
    let res = client
        .post("/v1/dashboards/another_dashboard")
        .body(r#"{"title": "Another Dashboard"}"#)
        .send()
        .await;
    assert_eq!(res.status(), StatusCode::OK);

    // 4. List dashboards - should have 2
    let res = client.get("/v1/dashboards").send().await;
    assert_eq!(res.status(), StatusCode::OK);
    let body: Value = res.json().await;
    let dashboards = body.get("dashboards").unwrap().as_array().unwrap();
    assert_eq!(dashboards.len(), 2);

    let names: Vec<&str> = dashboards
        .iter()
        .map(|d| d.get("name").unwrap().as_str().unwrap())
        .collect();
    assert!(names.contains(&"test_dashboard"));
    assert!(names.contains(&"another_dashboard"));

    // 5. Update a dashboard by posting again with new definition
    let updated_definition = r#"{"title": "Updated Dashboard", "panels": [{"id": 1}]}"#;
    let res = client
        .post("/v1/dashboards/test_dashboard")
        .body(updated_definition)
        .send()
        .await;
    assert_eq!(res.status(), StatusCode::OK);

    let body: Value = res.json().await;
    let dashboards = body.get("dashboards").unwrap().as_array().unwrap();
    assert_eq!(dashboards.len(), 1);
    assert_eq!(dashboards[0].get("name").unwrap(), "test_dashboard");

    // Verify the definition was updated by listing again
    let res = client.get("/v1/dashboards").send().await;
    assert_eq!(res.status(), StatusCode::OK);
    let body: Value = res.json().await;
    let dashboards = body.get("dashboards").unwrap().as_array().unwrap();
    assert_eq!(dashboards.len(), 2);

    // Find test_dashboard and verify it has updated definition
    let test_db = dashboards
        .iter()
        .find(|d| d.get("name").unwrap() == "test_dashboard")
        .unwrap();
    assert_eq!(
        test_db.get("definition").unwrap(),
        r#"{"title": "Updated Dashboard", "panels": [{"id": 1}]}"#
    );

    // 6. Delete one dashboard
    let res = client.delete("/v1/dashboards/test_dashboard").send().await;
    assert_eq!(res.status(), StatusCode::OK);
    let body: Value = res.json().await;
    let dashboards = body.get("dashboards").unwrap().as_array().unwrap();
    assert_eq!(dashboards.len(), 1);
    assert_eq!(dashboards[0].get("name").unwrap(), "test_dashboard");

    // 7. List dashboards - should have 1
    let res = client.get("/v1/dashboards").send().await;
    assert_eq!(res.status(), StatusCode::OK);
    let body: Value = res.json().await;
    let dashboards = body.get("dashboards").unwrap().as_array().unwrap();
    assert_eq!(dashboards.len(), 1);
    assert_eq!(dashboards[0].get("name").unwrap(), "another_dashboard");

    // 8. Delete the remaining dashboard
    let res = client
        .delete("/v1/dashboards/another_dashboard")
        .send()
        .await;
    assert_eq!(res.status(), StatusCode::OK);

    // 9. List dashboards - should be empty
    let res = client.get("/v1/dashboards").send().await;
    assert_eq!(res.status(), StatusCode::OK);
    let body: Value = res.json().await;
    let dashboards = body.get("dashboards").unwrap().as_array().unwrap();
    assert!(dashboards.is_empty());

    guard.remove_all().await;
}

#[cfg(not(feature = "dashboard"))]
pub async fn test_dashboard_api(_: StorageType) {}

#[apply(both_deployment_cases)]
async fn test_prometheus_skip_wal(distributed: bool) {
    let mut cases = Vec::new();
    let prom = api::prom_store::remote::WriteRequest {
        timeseries: prom_store::mock_timeseries(),
        ..Default::default()
    };
    let mut prom_case = HttpWalCase::new(
        "Prometheus v1",
        "/v1/prometheus/write",
        "application/x-protobuf",
        prom_store::snappy_compress(&prom.encode_to_vec()).unwrap(),
    );
    prom_case.headers.push(("content-encoding", "snappy"));
    cases.push(prom_case);
    let prom_v2 = servers::prom_remote_write::v2::test_util::request_with_labels_and_samples(
        vec![
            (prom_store::METRIC_NAME_LABEL, "wal_prom_v2"),
            ("host", "a"),
        ],
        vec![api::greptime_proto::io::prometheus::write::v2::Sample {
            value: 1.0,
            timestamp: 1700000000000,
            start_timestamp: 0,
        }],
    );
    let mut prom_v2_case = HttpWalCase::new(
        "Prometheus v2",
        "/v1/prometheus/write",
        "application/x-protobuf;proto=io.prometheus.write.v2.Request",
        prom_store::snappy_compress(&prom_v2.encode_to_vec()).unwrap(),
    );
    prom_v2_case.headers.push(("content-encoding", "snappy"));
    cases.push(prom_v2_case);
    check_http_skip_wal("prometheus", &cases, distributed).await;
}

pub async fn test_prometheus_remote_write(store_type: StorageType) {
    common_telemetry::init_default_ut_logging();
    let (app, mut guard) =
        setup_test_prom_app_with_frontend(store_type, "prometheus_remote_write").await;
    let client = TestClient::new(app).await;

    // write snappy encoded data
    let write_request = WriteRequest {
        timeseries: prom_store::mock_timeseries(),
        ..Default::default()
    };
    let serialized_request = write_request.encode_to_vec();
    let compressed_request =
        prom_store::snappy_compress(&serialized_request).expect("failed to encode snappy");

    let res = client
        .post("/v1/prometheus/write")
        .header("Content-Encoding", "snappy")
        .body(compressed_request)
        .send()
        .await;
    assert_eq!(res.status(), StatusCode::NO_CONTENT);

    // The direct Prom remote-write handler creates tables without going through
    // the generic inserter. Its submitted events must retain this origin.
    wait_for_event_data(
        &client,
        "SELECT DISTINCT json_to_string(event_context) FROM greptime_private.events WHERE type IN ('create_table', 'create_logical_tables') AND json_get_string(procedure_trigger, 'type') = 'Submitted' AND json_get_string(event_context, 'protocol') = 'prometheus' AND json_get_string(event_context, 'reason') = 'auto_create'",
        r#"[["{\"protocol\":\"prometheus\",\"reason\":\"auto_create\"}"]]"#,
    )
    .await;

    let expected = "[[\"demo\"],[\"demo_metrics\"],[\"demo_metrics_with_nanos\"],[\"greptime_physical_table\"],[\"metric1\"],[\"metric2\"],[\"metric3\"],[\"mito\"],[\"multi_labels\"],[\"numbers\"],[\"phy\"],[\"phy2\"],[\"phy_ns\"]]";
    validate_data("prometheus_remote_write", &client, "show tables;", expected).await;
    validate_data(
        "prometheus_remote_write_default_partitions",
        &client,
        "select count(*) from information_schema.partitions where table_name = 'greptime_physical_table'",
        "[[16]]",
    )
    .await;

    let table_val = "[[1000,3.0,\"z001\",\"test_host1\"],[2000,4.0,\"z001\",\"test_host1\"]]";
    validate_data(
        "prometheus_remote_write",
        &client,
        "select * from metric2",
        table_val,
    )
    .await;

    // A metric-engine logical table stores its rows in the shared physical
    // table, so reading them back from SST files goes through a different
    // column mapping than the memtable read does.
    flush_table(&client, "metric2").await;
    validate_data(
        "prometheus_remote_write_after_flush",
        &client,
        "select * from metric2",
        table_val,
    )
    .await;

    // Prom RW tables carry the metric identity; type is inferred from naming.
    validate_data(
        "prometheus_remote_write_semantic_identity",
        &client,
        "select count(*) from information_schema.tables where table_name = 'metric2' \
         and create_options like '%greptime.semantic.signal_type=metric%' \
         and create_options like '%greptime.semantic.source=prometheus%' \
         and create_options like '%greptime.semantic.metric.metadata_quality=inferred%';",
        "[[1]]",
    )
    .await;

    // Write snappy encoded data with new labels
    let write_request = WriteRequest {
        timeseries: mock_timeseries_new_label(),
        ..Default::default()
    };
    let serialized_request = write_request.encode_to_vec();
    let compressed_request =
        prom_store::snappy_compress(&serialized_request).expect("failed to encode snappy");

    let res = client
        .post("/v1/prometheus/write")
        .header("Content-Encoding", "snappy")
        .body(compressed_request)
        .send()
        .await;

    assert_eq!(res.status(), StatusCode::NO_CONTENT);

    // Adding a label is handled by PendingRowsSchemaAlterer, which is another
    // direct DDL path outside the generic inserter.
    wait_for_event_data(
        &client,
        "SELECT DISTINCT json_to_string(event_context) FROM greptime_private.events WHERE type IN ('alter_table', 'alter_logical_tables') AND json_get_string(procedure_trigger, 'type') = 'Submitted' AND json_get_string(event_context, 'protocol') = 'prometheus' AND json_get_string(event_context, 'reason') = 'auto_alter'",
        r#"[["{\"protocol\":\"prometheus\",\"reason\":\"auto_alter\"}"]]"#,
    )
    .await;

    guard.remove_all().await;
}

pub async fn test_prometheus_remote_write_v2(store_type: StorageType) {
    common_telemetry::init_default_ut_logging();
    let (app, mut guard) =
        setup_test_prom_app_with_frontend(store_type, "prometheus_remote_write_v2").await;
    let client = TestClient::new(app).await;

    let write_request = remote_write_v2::request_with_labels_and_samples(
        vec![
            (prom_store::METRIC_NAME_LABEL, "remote_write_v2_total"),
            ("job", "api"),
            ("instance", "localhost:9090"),
        ],
        vec![
            RemoteWriteV2Sample {
                value: 42.0,
                timestamp: 1000,
                start_timestamp: 0,
            },
            RemoteWriteV2Sample {
                value: 43.0,
                timestamp: 2000,
                start_timestamp: 0,
            },
        ],
    );
    let serialized_request = write_request.encode_to_vec();
    let compressed_request =
        prom_store::snappy_compress(&serialized_request).expect("failed to encode snappy");

    let res = client
        .post("/v1/prometheus/write")
        .header("Content-Encoding", "snappy")
        .header(
            "Content-Type",
            "application/x-protobuf;proto=io.prometheus.write.v2.Request",
        )
        .body(compressed_request)
        .send()
        .await;
    assert_eq!(res.status(), StatusCode::NO_CONTENT);
    let headers = res.headers();
    assert_remote_write_v2_written_headers(&headers, "2");
    assert!(res.text().await.is_empty());

    validate_data(
        "prometheus_remote_write_v2_rows",
        &client,
        "select greptime_timestamp, greptime_value, job, instance from remote_write_v2_total order by greptime_timestamp;",
        "[[1000,42.0,\"api\",\"localhost:9090\"],[2000,43.0,\"api\",\"localhost:9090\"]]",
    )
        .await;

    validate_data(
        "prometheus_remote_write_v2_semantic_identity",
        &client,
        "select count(*) from information_schema.tables where table_name = 'remote_write_v2_total' \
         and create_options like '%greptime.semantic.signal_type=metric%' \
         and create_options like '%greptime.semantic.source=prometheus%' \
         and create_options like '%greptime.semantic.metric.metadata_quality=inferred%';",
        "[[1]]",
    )
    .await;

    // A series carrying inline metadata (v2 senders SHOULD) upgrades its
    // table's quality to declared, with the metric type and the unit
    // canonicalised from the OpenMetrics word to UCUM.
    let mut write_request = remote_write_v2::request_with_labels_and_samples(
        vec![
            (prom_store::METRIC_NAME_LABEL, "remote_write_v2_typed_total"),
            ("job", "api"),
        ],
        vec![RemoteWriteV2Sample {
            value: 1.0,
            timestamp: 1000,
            start_timestamp: 0,
        }],
    );
    let unit_ref = write_request.symbols.len() as u32;
    write_request.symbols.push("seconds".to_string());
    write_request.timeseries[0].metadata = Some(RemoteWriteV2Metadata {
        r#type: RemoteWriteV2MetricType::Counter as i32,
        help_ref: 0,
        unit_ref,
    });
    let compressed_request = prom_store::snappy_compress(&write_request.encode_to_vec())
        .expect("failed to encode snappy");
    let res = client
        .post("/v1/prometheus/write")
        .header("Content-Encoding", "snappy")
        .header(
            "Content-Type",
            "application/x-protobuf;proto=io.prometheus.write.v2.Request",
        )
        .body(compressed_request)
        .send()
        .await;
    assert_eq!(res.status(), StatusCode::NO_CONTENT);

    validate_data(
        "prometheus_remote_write_v2_declared_metadata",
        &client,
        "select count(*) from information_schema.tables where table_name = 'remote_write_v2_typed_total' \
         and create_options like '%greptime.semantic.metric.type=counter%' \
         and create_options like '%greptime.semantic.metric.unit=s%' \
         and create_options like '%greptime.semantic.metric.metadata_quality=declared%';",
        "[[1]]",
    )
    .await;

    let res = client
        .get("/v1/prometheus/api/v1/metadata?metric=remote_write_v2_typed_total")
        .send()
        .await;
    assert_eq!(res.status(), StatusCode::OK);
    let body = res.json::<PrometheusJsonResponse>().await;
    assert_eq!(
        serde_json::to_string_pretty(&body).unwrap(),
        r#"{
  "status": "success",
  "data": {
    "remote_write_v2_typed_total": [
      {
        "type": "counter",
        "unit": "seconds",
        "help": ""
      }
    ]
  }
}"#
    );

    guard.remove_all().await;
}

/// The Prometheus release these native-histogram expectations follow: **v3.15.0**.
///
/// That is the release the checked-in golden fixtures name in their own headers - the aggregate,
/// range and histogram case files under `src/promql/src/` were all generated by a v3.15.0 engine -
/// so a reader can look up the behaviour this route reproduces. Each expectation states the value
/// it wants rather than comparing against a running Prometheus.
const PROMETHEUS_REFERENCE: &str = "v3.15.0";

/// Writes one native histogram through Remote Write 2.0.
///
/// `positive_deltas` holds *increments*, not bucket counts, so the two entries are derived from
/// `count`: decoding accumulates them and the server rejects a payload whose bucket total disagrees
/// with its count.
async fn write_native_histogram(
    client: &TestClient,
    labels: &[(&str, &str)],
    timestamp: i64,
    count: u64,
    sum: f64,
) {
    let mut request = remote_write_v2::request_with_labels_and_samples(labels.to_vec(), vec![]);
    let label_refs = labels
        .iter()
        .flat_map(|(name, value)| {
            let name_ref = request.symbols.iter().position(|s| s == name).unwrap() as u32;
            let value_ref = request.symbols.iter().position(|s| s == value).unwrap() as u32;
            [name_ref, value_ref]
        })
        .collect();
    // The buckets have to add up to `count`, and `positive_deltas` holds *increments*, so the
    // second entry is the difference between the two bucket counts rather than the second count.
    // The server rejects a payload whose totals disagree, which is what caught the earlier
    // attempt at writing the two independently.
    let first = count / 2;
    let second = count - first;
    request.timeseries.push(RemoteWriteV2TimeSeries {
        labels_refs: label_refs,
        histograms: vec![Histogram {
            count: Some(Count::CountInt(count)),
            sum,
            schema: 1,
            positive_spans: vec![BucketSpan {
                offset: 0,
                length: 2,
            }],
            positive_deltas: vec![
                i64::try_from(first).expect("count fits a bucket delta"),
                i64::try_from(second - first).expect("count fits a bucket delta"),
            ],
            reset_hint: 2,
            timestamp,
            ..Default::default()
        }],
        ..Default::default()
    });
    let payload = prom_store::snappy_compress(&request.encode_to_vec()).unwrap();
    let response = client
        .post("/v1/prometheus/write")
        .header("Content-Encoding", "snappy")
        .header(
            "Content-Type",
            "application/x-protobuf;proto=io.prometheus.write.v2.Request",
        )
        .body(payload)
        .send()
        .await;
    // The body carries the server's reason, which is what a rejected write has to report.
    let status = response.status();
    let body = response.text().await;
    assert_eq!(status, StatusCode::NO_CONTENT, "write rejected: {body}");
}

pub async fn test_remote_write_v2_histogram_flush_native_consistency(store_type: StorageType) {
    let (observer, plugins) = NativeFusedObserver::install();
    let instance = native_promql_standalone(
        "remote_write_v2_histogram_flush_native_consistency",
        store_type,
        0,
        plugins,
    )
    .await;
    let client = prom_client(&instance).await;
    write_native_histogram(
        &client,
        &[
            (prom_store::METRIC_NAME_LABEL, "native_histogram_flush"),
            ("job", "api"),
        ],
        3000,
        5,
        10.0,
    )
    .await;
    observer.clear();
    let first = client
        .get("/v1/prometheus/api/v1/query?query=native_histogram_flush&time=3")
        .header("x-greptime-hints", "query.experimental_native_promql=true")
        .send()
        .await;
    assert_eq!(first.status(), StatusCode::OK);
    let first: Value = first.json().await;
    assert_eq!(first["data"]["result"][0]["histogram"][1]["count"], "5");
    assert_eq!(first["data"]["result"][0]["histogram"][1]["sum"], "10");
    observer.take("histogram before flush");
    tests_integration::test_util::execute_sql(
        instance.fe_instance(),
        "ADMIN FLUSH_TABLE('native_histogram_flush')",
    )
    .await;
    write_native_histogram(
        &client,
        &[
            (prom_store::METRIC_NAME_LABEL, "native_histogram_flush"),
            ("job", "api"),
        ],
        6000,
        8,
        20.0,
    )
    .await;
    tests_integration::test_util::execute_sql(
        instance.fe_instance(),
        "ADMIN FLUSH_TABLE('native_histogram_flush')",
    )
    .await;
    observer.clear();
    let second = client
        .get("/v1/prometheus/api/v1/query?query=native_histogram_flush&time=6")
        .header("x-greptime-hints", "query.experimental_native_promql=true")
        .send()
        .await;
    assert_eq!(second.status(), StatusCode::OK);
    let second: Value = second.json().await;
    assert_eq!(second["data"]["result"][0]["histogram"][1]["count"], "8");
    assert_eq!(second["data"]["result"][0]["histogram"][1]["sum"], "20");
    observer.take("histogram after flush");
}

pub async fn test_remote_write_v2_histogram_native_partitions(store_type: StorageType) {
    let (observer, plugins) = NativeFusedObserver::install();
    let instance = native_promql_standalone(
        "remote_write_v2_histogram_native_partitions",
        store_type,
        4,
        plugins,
    )
    .await;
    let client = prom_client(&instance).await;
    for index in 0..8 {
        let job = format!("job{index}");
        let host = format!("host{index}");
        write_native_histogram(
            &client,
            &[
                (prom_store::METRIC_NAME_LABEL, "native_histogram_parts"),
                ("job", &job),
                ("instance", &host),
            ],
            index * 1000,
            5 + index as u64,
            10.0 + index as f64,
        )
        .await;
        tests_integration::test_util::execute_sql(
            instance.fe_instance(),
            "ADMIN FLUSH_TABLE('native_histogram_parts')",
        )
        .await;
    }
    observer.clear();
    let response = client
        .get("/v1/prometheus/api/v1/query?query=native_histogram_parts&time=7")
        .header(
            "x-greptime-hints",
            "query.experimental_native_promql=true,query_parallelism=4",
        )
        .send()
        .await;
    assert_eq!(response.status(), StatusCode::OK);
    let body: Value = response.json().await;
    let results = body["data"]["result"].as_array().unwrap();
    assert_eq!(results.len(), 8);
    // Every series has to come back carrying the histogram it was written with: the counts differ
    // per series, so a route that dropped or reordered them would not reproduce this map.
    let mut written: BTreeMap<String, String> = BTreeMap::new();
    for index in 0..8u64 {
        written.insert(format!("job{index}"), (5 + index).to_string());
    }
    for result in results {
        let job = result["metric"]["job"].as_str().expect("a job label");
        // Take the entry rather than reading it: a duplicated `job` would then fail as unexpected,
        // and a missing one is caught by the emptiness check below.
        let expected = written
            .remove(job)
            .unwrap_or_else(|| panic!("unexpected or duplicate series: `{job}`"));
        assert_eq!(
            result["histogram"][1]["count"].as_str(),
            Some(expected.as_str()),
            "the histogram of `{job}` as {PROMETHEUS_REFERENCE} renders it"
        );
    }
    assert!(written.is_empty(), "missing series: {written:?}");
    let fused = observer.take("histogram partitions");
    let metrics = node_metric_set(&fused);
    let mut partitions = BTreeMap::new();
    let mut samples = BTreeMap::new();
    for metric in metrics.iter() {
        let Some(partition) = metric.partition() else {
            continue;
        };
        let MetricValue::Count { count, .. } = metric.value() else {
            continue;
        };
        let by_partition = match metric.value().name() {
            "native.root.output_values" => &mut partitions,
            "native.root.input_samples" => &mut samples,
            _ => continue,
        };
        *by_partition.entry(partition).or_insert(0usize) += count.value();
    }
    // A partition-local tree publishes on the owners the canonical router hashed the series onto,
    // so which partition reports a given histogram - and how many partitions report at all - is the
    // router's hash of the series it was delivered, not a property of the statement. The total is:
    // every series answers once at the single instant this query evaluates at, so the partitions
    // together report exactly as many values as the result holds.
    assert_eq!(
        results.len(),
        partitions.values().sum::<usize>(),
        "the native partitions reported a different number of values than the result holds: \
         {partitions:?}"
    );
    // Routing hashes each series' label set, so eight series over four owners can legitimately leave
    // one of them empty. What the topology has to guarantee is that the series are spread over more
    // than one owner - otherwise the merge this test exists for is never exercised - and that the
    // routing loses none of them.
    let non_empty = partitions.values().filter(|count| **count > 0).count();
    assert!(
        non_empty >= 2,
        "the fused producer must run on more than one partition: {partitions:?}"
    );
    // An owner that published values is one that read the samples they were computed from; an owner
    // that was handed nothing reports neither.
    for (partition, values) in &partitions {
        assert_eq!(
            *values > 0,
            samples.get(partition).is_some_and(|samples| *samples > 0),
            "partition {partition} must read samples exactly when it publishes values; values: \
             {partitions:?}, samples: {samples:?}"
        );
    }
}

pub async fn test_remote_write_v2_histogram_native_range_function(store_type: StorageType) {
    let (observer, plugins) = NativeFusedObserver::install();
    let instance = native_promql_standalone(
        "remote_write_v2_histogram_native_range_function",
        store_type,
        0,
        plugins,
    )
    .await;
    let client = prom_client(&instance).await;
    let metric = "native_histogram_range";
    let labels = &[
        (prom_store::METRIC_NAME_LABEL, metric),
        ("job", "api"),
        ("__unit__", "s"),
    ];
    for (timestamp, count, sum) in [(1000, 5, 1e16), (2000, 2, 1.0), (3000, 8, -1e16)] {
        write_native_histogram_sample(
            &client,
            labels,
            common_query::native_histogram::CUSTOM_BUCKETS_SCHEMA,
            vec![0.0],
            timestamp,
            count,
            sum,
        )
        .await;
    }

    // Dropping `__unit__` with the metric name requires a fused producer and consumer.
    for (native, expected_fused_nodes) in [(true, 2), (false, 0)] {
        for (function, expected) in [
            ("sum_over_time", (15.0, 1.0)),
            ("avg_over_time", (5.0, 1.0 / 3.0)),
        ] {
            observer.clear();
            let query = format!("{function}({metric}[1m])");
            let response = client
                .get(&format!(
                    "/v1/prometheus/api/v1/query?query={}&time=3",
                    encode(&query)
                ))
                .header(
                    "x-greptime-hints",
                    format!("query.experimental_native_promql={native}"),
                )
                .send()
                .await;
            assert_eq!(response.status(), StatusCode::OK);
            let body: Value = response.json().await;
            assert_eq!(body["data"]["resultType"], "vector");
            let result = &body["data"]["result"][0];
            assert_eq!(result["histogram"][0], 3.0);
            assert_eq!(
                histogram_fields(result),
                expected,
                "{query}, native={native}"
            );
            assert_eq!(
                observer.0.lock().unwrap().len(),
                expected_fused_nodes,
                "{query}, native={native}"
            );
        }
    }
}

/// A native histogram answer crosses a canonical merge on a real metric table.
///
/// A binding that carries `__unit__` holds two series that agree on everything else, and a kernel
/// that drops the metadata labels removes `__unit__` with the name, so such a statement pays a
/// canonical merge. A nullable key column is not what that collection is for: the labels are the
/// whole of the drop's proof, and the `NULL`/`''` pair they cannot state is deliberately left
/// outside it. For a histogram answer the merge carries histogram frames, which is the pairing this
/// test pins end to end: the producer routes the pieces of one label set, the owner merges them with
/// the same kernel
/// it merges floats with, and the consumer answers what it collected.
///
/// The statement shapes here are the two sides of that crossing: `sum_over_time(h[1m])` answers the
/// histograms the merge collected, and `histogram_count(sum_over_time(h[1m]))` reduces them to
/// floats above it - so the boundary carries histograms while the statement answers a float.
pub async fn test_remote_write_v2_histogram_native_nullable_tag_boundary(store_type: StorageType) {
    let (observer, plugins) = NativeFusedObserver::install();
    let instance = native_promql_standalone(
        "remote_write_v2_histogram_native_nullable_tag_boundary",
        store_type,
        0,
        plugins,
    )
    .await;
    let client = prom_client(&instance).await;
    write_native_histogram(
        &client,
        &[
            (prom_store::METRIC_NAME_LABEL, "native_histogram_nullable"),
            ("job", "api"),
            ("__unit__", "s"),
        ],
        1000,
        5,
        10.0,
    )
    .await;
    write_native_histogram(
        &client,
        &[
            (prom_store::METRIC_NAME_LABEL, "native_histogram_nullable"),
            ("job", "api"),
            ("__unit__", "s"),
        ],
        3000,
        8,
        20.0,
    )
    .await;
    // The premise of this test, read off the table the writes created: `__unit__` is a tag of the
    // table, so a drop of the metadata labels removes a label two series could be told apart by and
    // the labels cannot prove it.
    validate_data(
        "native histogram metadata tag",
        &client,
        "select column_name, is_nullable from information_schema.columns \
         where table_schema = 'public' and table_name = 'native_histogram_nullable' \
         and column_name = '__unit__'",
        "[[\"__unit__\",\"YES\"]]",
    )
    .await;

    // A histogram answer standing on the collected merge: `sum_over_time` over a native histogram
    // drops the metadata labels, so the two writes' histograms travel through the boundary and the
    // answer is the one histogram the merge collected.
    observer.clear();
    let response = client
        .get("/v1/prometheus/api/v1/query?query=sum_over_time(native_histogram_nullable%5B1m%5D)&time=3")
        .header("x-greptime-hints", "query.experimental_native_promql=true")
        .send()
        .await;
    assert_eq!(response.status(), StatusCode::OK);
    let body: Value = response.json().await;
    assert_eq!(body["data"]["resultType"], "vector", "{body}");
    assert_eq!(body["data"]["result"][0]["histogram"][0], 3.0, "{body}");
    assert_eq!(
        body["data"]["result"][0]["histogram"][1]["count"], "13",
        "`sum_over_time` adds the counts of the merged histograms: {body}"
    );
    assert_eq!(
        body["data"]["result"][0]["histogram"][1]["sum"], "30",
        "`sum_over_time` adds the sums of the merged histograms: {body}"
    );
    let fused = observer.take_all("histogram answer over a nullable tag");
    assert_eq!(
        2,
        fused.len(),
        "the collected drop is a producer and a consumer: {fused:?}"
    );

    // The same boundary with a float answer above it: `histogram_count` maps the histograms the
    // merge collected to floats, so the frames crossing the boundary are still histograms while the
    // statement publishes a float column. This is the shape the removed fallback used to refuse for
    // the histogram case and the only one that ever worked here, and both now take one route.
    observer.clear();
    let response = client
        .get("/v1/prometheus/api/v1/query?query=histogram_count(sum_over_time(native_histogram_nullable%5B1m%5D))&time=3")
        .header("x-greptime-hints", "query.experimental_native_promql=true")
        .send()
        .await;
    assert_eq!(response.status(), StatusCode::OK);
    let body: Value = response.json().await;
    assert_eq!(body["data"]["resultType"], "vector", "{body}");
    assert_eq!(
        body["data"]["result"][0]["value"][1].as_str(),
        Some("13.0"),
        "`histogram_count` counts the merged histograms' samples: {body}"
    );
    let fused = observer.take_all("float answer over a histogram boundary");
    assert_eq!(
        2,
        fused.len(),
        "the collected drop is a producer and a consumer: {fused:?}"
    );

    // `rate` is the same crossing over a window: a histogram answer whose count and sum the merge
    // carries, compared against the existing plan's answer so the crossing is judged by the number
    // rather than by the shape alone.
    let url = "/v1/prometheus/api/v1/query?query=rate(native_histogram_nullable%5B5m%5D)&time=4";
    observer.clear();
    let native = client
        .get(url)
        .header("x-greptime-hints", "query.experimental_native_promql=true")
        .send()
        .await;
    assert_eq!(native.status(), StatusCode::OK);
    let native: Value = native.json().await;
    let legacy = client.get(url).send().await;
    assert_eq!(legacy.status(), StatusCode::OK);
    let legacy: Value = legacy.json().await;
    assert_eq!(
        native["data"]["result"], legacy["data"]["result"],
        "`rate(h[5m])`: the native answer differs from the existing plan's"
    );
    // The two writes 2s apart are `count` 5 and `8` with `sum` 10 and 20, and the 5m window at the
    // instant `4` extrapolates that over the range: (8 - 5) / 300s and (20 - 10) / 300s, in seconds.
    assert_eq!(
        (
            native["data"]["result"][0]["histogram"][1]["count"].as_str(),
            native["data"]["result"][0]["histogram"][1]["sum"].as_str(),
        ),
        (Some("0.02"), Some("0.06666666666666667")),
        "`rate(h[5m])` answered {native}"
    );
    let fused = observer.take_all("histogram rate over a nullable tag");
    let descriptions = fused
        .iter()
        .map(|node| {
            datafusion::physical_plan::displayable(node.as_ref())
                .one_line()
                .to_string()
        })
        .collect::<Vec<_>>();
    // How many fused nodes a raw window's boundary executes is a property of where its regions run
    // it, so this asks what the executed plan carries instead: a canonical merge standing on the
    // histogram window, which is the pairing the answer above is computed through.
    assert!(
        descriptions.iter().any(|description| description
            .contains("Merge: canonical label-set merge")
            && description.contains("Window: rate ")),
        "`rate(h[5m])` executed no canonical merge over its histogram window: {descriptions:?}"
    );
}

/// Scalar arithmetic over native histograms stays on the native route and scales the payload.
///
/// `h * 2` and `h / 2` scale every bucket. `-h` is the same multiply by a negative factor, which
/// also turns the counter into a gauge, as Prometheus' own `Histogram.Mul` does. `2 / h` has no
/// histogram answer, so that position is dropped rather than failing the query - the scalar
/// division arithmetic of Prometheus returns a float only for a float input.
///
/// None of these reach the float-only arithmetic the range kernels use, so a query that passed
/// admission could still fail at execution; these results are what proves it does not.
pub async fn test_remote_write_v2_histogram_native_arithmetic(store_type: StorageType) {
    let (observer, plugins) = NativeFusedObserver::install();
    let instance = native_promql_standalone(
        "remote_write_v2_histogram_native_arithmetic",
        store_type,
        0,
        plugins,
    )
    .await;
    let client = prom_client(&instance).await;
    write_native_histogram(
        &client,
        &[
            (prom_store::METRIC_NAME_LABEL, "native_histogram_arithmetic"),
            ("job", "api"),
        ],
        1000,
        10,
        20.0,
    )
    .await;

    // `count` and `sum` of the one returned histogram, as the response writes them.
    let histogram_of = |body: &Value| -> (String, String) {
        (
            body["data"]["result"][0]["histogram"][1]["count"]
                .as_str()
                .unwrap_or_else(|| panic!("no histogram count in {body}"))
                .to_string(),
            body["data"]["result"][0]["histogram"][1]["sum"]
                .as_str()
                .unwrap_or_else(|| panic!("no histogram sum in {body}"))
                .to_string(),
        )
    };

    for (query, expected_count, expected_sum) in [
        ("native_histogram_arithmetic%20%2A%202", "20", "40"),
        ("native_histogram_arithmetic%20%2F%202", "5", "10"),
        ("-native_histogram_arithmetic", "-10", "-20"),
    ] {
        observer.clear();
        let response = client
            .get(&format!("/v1/prometheus/api/v1/query?query={query}&time=1"))
            .header("x-greptime-hints", "query.experimental_native_promql=true")
            .send()
            .await;
        assert_eq!(response.status(), StatusCode::OK, "{query}");
        let body: Value = response.json().await;
        assert_eq!(body["data"]["resultType"], "vector", "{query}: {body}");
        assert_eq!(
            histogram_of(&body),
            (expected_count.to_string(), expected_sum.to_string()),
            "{query}: {body}"
        );
        // Scalar arithmetic over a histogram drops the metadata labels, and the labels prove that
        // drop here: the table binds one metric and carries no metadata label among its tags, so
        // nothing is collected and the statement runs as one fused node. A shape whose drop is not
        // proved - a rewrite that folds label sets, or a tag such as `__unit__` - keeps the pair a
        // canonical merge lowers to, a producer that scales each partition's histograms and the
        // consumer above the router. Either way every node is the fused route, and the scaled counts
        // and sums asserted above are what proves the payload survived.
        let fused = observer.take_all(query);
        assert!(
            (1..=2).contains(&fused.len()),
            "{query}: the statement is one node, or the producer and consumer of a boundary: {fused:?}"
        );
    }

    // `2 / h` admits but has no histogram answer: the position is dropped, so the query succeeds
    // with an empty result rather than failing at execution or falling back to the float path.
    observer.clear();
    let response = client
        .get("/v1/prometheus/api/v1/query?query=2%20%2F%20native_histogram_arithmetic&time=1")
        .header("x-greptime-hints", "query.experimental_native_promql=true")
        .send()
        .await;
    assert_eq!(response.status(), StatusCode::OK);
    let body: Value = response.json().await;
    assert_eq!(
        body["data"]["result"].as_array().map(Vec::len),
        Some(0),
        "`2 / h` should drop the histogram position: {body}"
    );
    // `2 / h` drops the histogram position and answers nothing, but it is still the same statement
    // kind on the same drop: the labels prove that drop here, so nothing is collected and the
    // statement runs as one fused node that scales each partition's histograms, drops them and
    // answers the empty result. A shape whose drop is not proved keeps the producer/consumer pair a
    // canonical merge lowers to, which is why either count is the route's own.
    let fused = observer.take_all("histogram arithmetic: scalar over histogram");
    assert!(
        (1..=2).contains(&fused.len()),
        "`2 / h`: the statement is one node, or the producer and consumer of a boundary: {fused:?}"
    );
}

/// Executes a public PromQL request and checks the binary node actually used, without assuming how
/// many fused producers or children the physical plan contains.
async fn native_histogram_composition_query(
    client: &TestClient,
    observer: &NativeFusedObserver,
    route: &PromRouteObserver,
    query: &str,
    parameters: &str,
) -> (StatusCode, Value) {
    observer.clear();
    let response = client
        .get(&format!(
            "/v1/prometheus/api/v1/{parameters}&query={}",
            encode(query)
        ))
        .header("x-greptime-hints", "query.experimental_native_promql=true")
        .send()
        .await;
    let status = response.status();
    let body: Value = response.json().await;

    let descriptions = observer
        .take_all(query)
        .iter()
        .map(|node| {
            datafusion::physical_plan::displayable(node.as_ref())
                .one_line()
                .to_string()
        })
        .collect::<Vec<_>>();
    // The tree a fused node prints names its own nodes, indented by depth inside the
    // `native_tree=[ ... ]` block, so the binary is found by its node line rather than by the
    // operator line (which prints the tree, not the statement).
    assert!(
        descriptions.iter().any(|description| {
            description
                .lines()
                .any(|line| line.trim_start().starts_with("Binary:"))
        }),
        "`{query}` did not execute a native Binary: {descriptions:?}; response: {body}"
    );
    let nodes = plan_nodes(&route.take_plan());
    assert!(
        nodes
            .iter()
            .all(|node| { !node["name"].as_str().unwrap_or_default().contains("Join") }),
        "`{query}` executed a legacy join: {nodes:?}"
    );
    (status, body)
}

/// Composed histogram frames retain their values, annotations and matching semantics over HTTP.
pub async fn test_remote_write_v2_histogram_native_composition(store_type: StorageType) {
    let (observer, plugins) = NativeFusedObserver::install();
    let route = Arc::new(PromRouteObserver::default());
    plugins.insert::<PromQueryInterceptorRef<servers::error::Error>>(route.clone());
    let instance = native_promql_standalone(
        "remote_write_v2_histogram_native_composition",
        store_type,
        0,
        plugins,
    )
    .await;
    let client = prom_client(&instance).await;

    for (metric, job, instance_label, timestamp, count, sum) in [
        ("native_comp_h", "api", "a", 1_000, 10, 20.0),
        // A later count of 1 makes losing the offset observable at the second range step.
        ("native_comp_h", "api", "a", 121_000, 1, 2.0),
        // For this other job, losing @ end() instead makes the first step return 3 rather than 4.
        ("native_comp_h", "anchor", "a", 1_000, 1, 2.0),
        ("native_comp_h", "anchor", "a", 61_000, 10, 20.0),
        ("native_comp_h", "anchor", "a", 121_000, 1, 2.0),
        ("native_comp_h2", "api", "a", 1_000, 4, 8.0),
        ("native_comp_h2", "other", "a", 1_000, 4, 8.0),
        ("native_comp_dups", "duplicate", "a", 1_000, 4, 8.0),
        ("native_comp_dups", "duplicate", "b", 1_000, 4, 8.0),
    ] {
        write_native_histogram(
            &client,
            &[
                (prom_store::METRIC_NAME_LABEL, metric),
                ("job", job),
                ("instance", instance_label),
            ],
            timestamp,
            count,
            sum,
        )
        .await;
    }
    for sql in [
        "CREATE TABLE native_comp_f (ts TIMESTAMP TIME INDEX, val DOUBLE, job STRING, PRIMARY KEY (job))",
        "INSERT INTO native_comp_f(job, val, ts) VALUES ('api', 2.0, 1000), ('duplicate', 2.0, 1000), ('api', 2.0, 61000), ('api', 9.0, 121000), ('anchor', 2.0, 61000), ('anchor', 9.0, 121000)",
    ] {
        tests_integration::test_util::execute_sql(instance.fe_instance(), sql).await;
    }

    // A counter histogram with a start timestamp strictly inside `(0, 3000]`, its window's only
    // sample: `rate` can answer that window through the start timestamp alone.
    let start_request = remote_write_v2::request_with_labels_and_histograms(
        vec![
            (prom_store::METRIC_NAME_LABEL, "native_comp_start"),
            ("job", "api"),
        ],
        vec![Histogram {
            count: Some(Count::CountInt(8)),
            sum: 10.0,
            schema: 1,
            positive_spans: vec![BucketSpan {
                offset: 0,
                length: 2,
            }],
            positive_deltas: vec![4, 0],
            reset_hint: 2,
            start_timestamp: 1_500,
            timestamp: 3_000,
            ..Default::default()
        }],
    );
    let payload = prom_store::snappy_compress(&start_request.encode_to_vec()).unwrap();
    let written = client
        .post("/v1/prometheus/write")
        .header("Content-Encoding", "snappy")
        .header(
            "Content-Type",
            "application/x-protobuf;proto=io.prometheus.write.v2.Request",
        )
        .body(payload)
        .send()
        .await;
    let status = written.status();
    let body = written.text().await;
    assert_eq!(status, StatusCode::NO_CONTENT, "write rejected: {body}");

    // The first sample has two equal buckets of 5; h2 has two equal buckets of 2.
    // Repeat the same public requests after flushing so the source can be memtable or SST.
    for phase in ["memtable", "flushed"] {
        if phase == "flushed" {
            for table in [
                "native_comp_h",
                "native_comp_h2",
                "native_comp_dups",
                "native_comp_f",
                "native_comp_start",
            ] {
                tests_integration::test_util::execute_sql(
                    instance.fe_instance(),
                    &format!("ADMIN FLUSH_TABLE('{table}')"),
                )
                .await;
            }
        }

        for (query, count, sum, bucket) in [
            (
                "native_comp_f{job=\"api\"} * on(job) native_comp_h",
                "20",
                "40",
                "10",
            ),
            (
                "native_comp_h / on(job) native_comp_f{job=\"api\"}",
                "5",
                "10",
                "2.5",
            ),
            (
                "native_comp_h + on(job) native_comp_h2{job=\"api\"}",
                "14",
                "28",
                "7",
            ),
            (
                "native_comp_h - on(job) native_comp_h2{job=\"api\"}",
                "6",
                "12",
                "3",
            ),
        ] {
            let (status, body) = native_histogram_composition_query(
                &client,
                &observer,
                &route,
                query,
                "query?time=1",
            )
            .await;
            assert_eq!(status, StatusCode::OK, "{phase}: {query}: {body}");
            assert_eq!(
                body,
                json!({
                    "status": "success",
                    "data": {"resultType": "vector", "result": [{
                        "metric": {"job": "api"},
                        "histogram": [1.0, {"count": count, "sum": sum, "buckets": [
                            [0, "0.7071067811865476", "1", bucket],
                            [0, "1", "1.4142135623730951", bucket]
                        ]}]
                    }]}
                }),
                "{phase}: {query}"
            );
        }

        // These selectors read one unpartitioned histogram table but hold disjoint match groups.
        // The real histogram/histogram pair cannot emit for `*` or `/`, so only a synthetic float
        // can produce a result. Whether that result carries the unsupported-pair Info follows the
        // operation the synthesized sample enters, not whether the pair was synthesized:
        // Prometheus runs the same `doBinOp` on a filled sample, so a pairing it supports
        // (`float * histogram`, `histogram / float`) stays silent, while one it does not
        // (`float / histogram`) is dropped and reported exactly as a matched pair would be.
        let left = "native_comp_h{job=\"api\"}";
        let right = "native_comp_h{job=\"anchor\"}";
        for (operator, expected, dropped_op) in [
            (
                "* on(job) fill(1)",
                vec![("anchor", "1", "2", "1"), ("api", "10", "20", "5")],
                None,
            ),
            (
                "* on(job) fill_left(1)",
                vec![("anchor", "1", "2", "1")],
                None,
            ),
            (
                "* on(job) fill_right(1)",
                vec![("api", "10", "20", "5")],
                None,
            ),
            (
                "/ on(job) fill_right(2)",
                vec![("api", "5", "10", "2.5")],
                None,
            ),
            // `fill_left(2)` answers the anchor series with the synthesized float on the left, so
            // the pair is `float / histogram`: division by a histogram has no kernel, and the
            // sample Prometheus would drop here is the one this reports.
            ("/ on(job) fill_left(2)", vec![], Some("/")),
        ] {
            let query = format!("{left} {operator} {right}");
            let (status, body) = native_histogram_composition_query(
                &client,
                &observer,
                &route,
                &query,
                "query?time=1",
            )
            .await;
            assert_eq!(status, StatusCode::OK, "{phase}: {query}: {body}");
            assert_eq!(body["status"], "success", "{phase}: {query}: {body}");
            assert_eq!(
                body["data"]["resultType"], "vector",
                "{phase}: {query}: {body}"
            );
            match dropped_op {
                Some(op) => assert_eq!(
                    body["infos"],
                    json!([format!(
                        "{op}: dropped native histogram samples because this binary operation is not supported for native histograms"
                    )]),
                    "{phase}: {query}: {body}"
                ),
                None => assert!(
                    body.get("infos").is_none(),
                    "a supported fill is not a dropped pair: {phase}: {query}: {body}"
                ),
            }
            assert!(body.get("warnings").is_none(), "{phase}: {query}: {body}");
            let mut rows = body["data"]["result"].as_array().unwrap().clone();
            rows.sort_by(|a, b| {
                a["metric"]["job"]
                    .as_str()
                    .cmp(&b["metric"]["job"].as_str())
            });
            let expected_rows: Vec<_> = expected
                .into_iter()
                .map(|(job, count, sum, bucket)| {
                    // The anchor fixture's count=1 has bucket counts [0, 1]; the HTTP histogram
                    // omits the first, zero-count bucket. The api fixture has two equal buckets.
                    let buckets = if job == "anchor" {
                        json!([[0, "1", "1.4142135623730951", bucket]])
                    } else {
                        json!([
                            [0, "0.7071067811865476", "1", bucket],
                            [0, "1", "1.4142135623730951", bucket]
                        ])
                    };
                    json!({
                        "metric": {"job": job},
                        "histogram": [1.0, {"count": count, "sum": sum, "buckets": buckets}]
                    })
                })
                .collect();
            assert_eq!(rows, expected_rows, "{phase}: {query}: {body}");
        }
        // A present, matched histogram/histogram pair still drops and reports its existing Info.
        let query = format!("{left} * on(job) {left}");
        let (status, body) =
            native_histogram_composition_query(&client, &observer, &route, &query, "query?time=1")
                .await;
        assert_eq!(status, StatusCode::OK, "{phase}: {query}: {body}");
        assert_eq!(
            body,
            json!({
                "status": "success",
                "data": {"resultType": "vector", "result": []},
                "infos": ["*: dropped native histogram samples because this binary operation is not supported for native histograms"]
            }),
            "{phase}: {query}"
        );

        // `clamp` is native-only here, so legacy fallback cannot produce these answers.
        for (query, op) in [
            (
                "clamp(native_comp_f{job=\"api\"}, 1, 2) + on(job) native_comp_h",
                "+",
            ),
            (
                "native_comp_h + on(job) clamp(native_comp_f{job=\"api\"}, 1, 2)",
                "+",
            ),
            ("native_comp_h * on(job) native_comp_h2{job=\"api\"}", "*"),
        ] {
            let (status, body) = native_histogram_composition_query(
                &client,
                &observer,
                &route,
                query,
                "query?time=1",
            )
            .await;
            assert_eq!(status, StatusCode::OK, "{phase}: {query}: {body}");
            assert_eq!(
                body,
                json!({
                    "status": "success",
                    "data": {"resultType": "vector", "result": []},
                    "infos": [format!("{op}: dropped native histogram samples because this binary operation is not supported for native histograms")]
                }),
                "{phase}: {query}"
            );
        }

        // A different match group, or a selector with no samples, must not fabricate a drop Info.
        for query in [
            "clamp(native_comp_f{job=\"api\"}, 1, 2) + on(job) native_comp_h2{job=\"other\"}",
            "native_comp_h * on(job) native_comp_h2{job=\"other\"}",
            "clamp(native_comp_f{job=\"absent\"}, 1, 2) + on(job) native_comp_h",
            "native_comp_h + on(job) clamp(native_comp_f{job=\"absent\"}, 1, 2)",
        ] {
            let (status, body) = native_histogram_composition_query(
                &client,
                &observer,
                &route,
                query,
                "query?time=1",
            )
            .await;
            assert_eq!(status, StatusCode::OK, "{phase}: {query}: {body}");
            assert_eq!(
                body,
                json!({"status": "success", "data": {"resultType": "vector", "result": []}}),
                "{phase}: {query}"
            );
        }

        // The duplicate group is on the right. It is an error both when it matches and when it
        // does not: both sides have samples, so the native matcher's presence gate is open.
        for job in ["duplicate", "api"] {
            let query =
                format!("clamp(native_comp_f{{job=\"{job}\"}}, 1, 2) + on(job) native_comp_dups");
            let (status, body) = native_histogram_composition_query(
                &client,
                &observer,
                &route,
                &query,
                "query?time=1",
            )
            .await;
            assert!(!status.is_success(), "{phase}: {query}: {body}");
            assert_eq!(body["status"], "error", "{phase}: {query}: {body}");
            let error = body["error"].as_str().expect("matching error message");
            assert!(
                error.contains("found duplicate series for the match group {job=\"duplicate\"} on the right hand-side of the operation at 1000 ms; many-to-many matching not allowed"),
                "{phase}: {query}: {body}"
            );
        }

        // The two operands of this binary read different kinds - a histogram count and a float
        // column - so no one tree composes them. The route was asked for and refuses the statement
        // by name; it is not planned another way.
        let query = "ceil(clamp(histogram_count(native_comp_h @ end() offset 1m), 1, 2) + on(job) native_comp_f{job=~\"api|anchor\"} @ start())";
        let response = client
            .get(&format!(
                "/v1/prometheus/api/v1/query_range?start=61&end=121&step=60s&query={}",
                encode(query)
            ))
            .header("x-greptime-hints", "query.experimental_native_promql=true")
            .send()
            .await;
        let status = response.status();
        let body: Value = response.json().await;
        assert!(!status.is_success(), "{phase}: {query}: {body}");
        assert_eq!(body["status"], "error", "{phase}: {query}: {body}");
        let error = body["error"].as_str().expect("a named refusal");
        assert!(
            error.contains(
                "Native PromQL route declined this expression: selectors_disagree_on_field_kind"
            ),
            "{phase}: {query}: {body}"
        );

        // The same two windows asked with the route explicitly off, so the legacy route answers
        // them and the observer proves it did. The engine option is a default here (this instance
        // sets it to `true`), so an unstated request would take the native route; stating `false`
        // is what selects the existing one. This is where the delegated kernel has to agree with
        // the native route: the raw sample's start timestamp is what lets `rate` measure the
        // window, while `* 1` gives that timestamp up, so the derived window has nothing to
        // measure against.
        for (query, expected_count) in [
            ("rate(native_comp_start[3s])", Some(8.0 / 3.0)),
            ("rate((native_comp_start * 1)[3s:1s])", None),
        ] {
            let res = client
                .get(&format!(
                    "/v1/prometheus/api/v1/query?query={}&time=3",
                    encode(query)
                ))
                .header("x-greptime-hints", "query.experimental_native_promql=false")
                .send()
                .await;
            let status = res.status();
            let body: Value = res.json().await;
            assert_eq!(status, StatusCode::OK, "{phase}: {query}: {body}");
            let results = body["data"]["result"]
                .as_array()
                .unwrap_or_else(|| panic!("{phase}: {query}: no result in {body}"));
            match expected_count {
                Some(count) => {
                    assert_eq!(results.len(), 1, "{phase}: {query}: {body}");
                    let reported: f64 = body["data"]["result"][0]["histogram"][1]["count"]
                        .as_str()
                        .unwrap_or_else(|| panic!("{phase}: {query}: no count in {body}"))
                        .parse()
                        .unwrap();
                    assert!(
                        (reported - count).abs() < 1e-12,
                        "{phase}: {query}: expected count {count}, got {body}"
                    );
                }
                None => assert!(
                    results.is_empty(),
                    "{phase}: {query}: `* 1` clears the start timestamp, so the derived window \
                     has nothing to measure: {body}"
                ),
            }
            assert!(
                body.get("infos").is_none() && body.get("warnings").is_none(),
                "{phase}: {query}: a counter histogram has nothing to report: {body}"
            );
            assert!(
                !executes_fused_series(&route.take_plan()),
                "{phase}: {query} did not run on the legacy route"
            );
        }
    }
}

/// A native histogram query that has something to warn about puts it in the response.
///
/// `rate` over a gauge histogram is the case: the kernel drops nothing but reports that the input
/// was the wrong flavor. The warning has to travel from the kernel through the executor and the
/// query's collector to the HTTP response, which is the whole channel this checks - a collector
/// the execution never reaches would leave `warnings` absent.
pub async fn test_remote_write_v2_histogram_native_annotations(store_type: StorageType) {
    let instance = native_promql_standalone(
        "native_histogram_annotations",
        store_type,
        0,
        Plugins::default(),
    )
    .await;
    let client = prom_client(&instance).await;

    // A gauge histogram, which `rate` reports as the wrong flavor.
    let mut request = remote_write_v2::request_with_labels_and_samples(
        vec![
            (
                prom_store::METRIC_NAME_LABEL,
                "native_histogram_annotations",
            ),
            ("job", "api"),
        ],
        vec![],
    );
    let name_ref = request
        .symbols
        .iter()
        .position(|s| s == prom_store::METRIC_NAME_LABEL)
        .unwrap() as u32;
    let metric_ref = request
        .symbols
        .iter()
        .position(|s| s == "native_histogram_annotations")
        .unwrap() as u32;
    let job_ref = request.symbols.iter().position(|s| s == "job").unwrap() as u32;
    let api_ref = request.symbols.iter().position(|s| s == "api").unwrap() as u32;
    request.timeseries.push(RemoteWriteV2TimeSeries {
        labels_refs: vec![name_ref, metric_ref, job_ref, api_ref],
        histograms: vec![
            Histogram {
                count: Some(Count::CountInt(4)),
                sum: 8.0,
                schema: 1,
                positive_spans: vec![BucketSpan {
                    offset: 0,
                    length: 2,
                }],
                // Increments: the two buckets hold 2 and 2, which sums to the count of 4.
                positive_deltas: vec![2, 0],
                // `CounterResetHint::Gauge`
                reset_hint: 3,
                timestamp: 2000,
                ..Default::default()
            },
            Histogram {
                count: Some(Count::CountInt(8)),
                sum: 16.0,
                schema: 1,
                positive_spans: vec![BucketSpan {
                    offset: 0,
                    length: 2,
                }],
                positive_deltas: vec![4, 0],
                reset_hint: 3,
                timestamp: 3000,
                ..Default::default()
            },
        ],
        ..Default::default()
    });
    let payload = prom_store::snappy_compress(&request.encode_to_vec()).unwrap();
    let response = client
        .post("/v1/prometheus/write")
        .header("Content-Encoding", "snappy")
        .header(
            "Content-Type",
            "application/x-protobuf;proto=io.prometheus.write.v2.Request",
        )
        .body(payload)
        .send()
        .await;
    let status = response.status();
    let body = response.text().await;
    assert_eq!(status, StatusCode::NO_CONTENT, "write rejected: {body}");

    let response = client
        .get("/v1/prometheus/api/v1/query?query=rate(native_histogram_annotations%5B1m%5D)&time=3")
        .header("x-greptime-hints", "query.experimental_native_promql=true")
        .send()
        .await;
    assert_eq!(response.status(), StatusCode::OK);
    let body: Value = response.json().await;
    let warnings = body["warnings"]
        .as_array()
        .unwrap_or_else(|| panic!("no warnings in {body}"));
    assert!(
        warnings.iter().any(|warning| warning
            .as_str()
            .is_some_and(|text| text.contains("should be a counter histogram"))),
        "the flavor warning did not reach the response: {body}"
    );
}

pub async fn test_remote_write_v2_histogram_prometheus_native_route(store_type: StorageType) {
    let (observer, plugins) = NativeFusedObserver::install();
    let instance = native_promql_standalone(
        "remote_write_v2_histogram_native_route",
        store_type,
        0,
        plugins,
    )
    .await;
    let client = prom_client(&instance).await;

    let mut request = remote_write_v2::request_with_labels_and_samples(
        vec![
            (prom_store::METRIC_NAME_LABEL, "native_histogram_e2e"),
            ("job", "api"),
        ],
        vec![],
    );
    let name_ref = request
        .symbols
        .iter()
        .position(|s| s == prom_store::METRIC_NAME_LABEL)
        .unwrap() as u32;
    let metric_ref = request
        .symbols
        .iter()
        .position(|s| s == "native_histogram_e2e")
        .unwrap() as u32;
    let job_ref = request.symbols.iter().position(|s| s == "job").unwrap() as u32;
    let api_ref = request.symbols.iter().position(|s| s == "api").unwrap() as u32;
    request.timeseries.push(RemoteWriteV2TimeSeries {
        labels_refs: vec![name_ref, metric_ref, job_ref, api_ref],
        histograms: vec![Histogram {
            count: Some(Count::CountInt(5)),
            sum: 10.0,
            schema: 1,
            positive_spans: vec![BucketSpan {
                offset: 0,
                length: 2,
            }],
            positive_deltas: vec![2, 1],
            reset_hint: 2,
            timestamp: 3000,
            ..Default::default()
        }],
        ..Default::default()
    });
    let payload = prom_store::snappy_compress(&request.encode_to_vec()).unwrap();
    let written = client
        .post("/v1/prometheus/write")
        .header("Content-Encoding", "snappy")
        .header(
            "Content-Type",
            "application/x-protobuf;proto=io.prometheus.write.v2.Request",
        )
        .body(payload)
        .send()
        .await;
    assert_eq!(written.status(), StatusCode::NO_CONTENT);

    let response = client
        .get("/v1/prometheus/api/v1/query?query=native_histogram_e2e&time=3")
        .header("x-greptime-hints", "query.experimental_native_promql=true")
        .send()
        .await;
    assert_eq!(response.status(), StatusCode::OK);
    let body: Value = response.json().await;
    assert_eq!(body["data"]["resultType"], "vector");
    assert_eq!(body["data"]["result"][0]["metric"]["job"], "api");
    assert_eq!(body["data"]["result"][0]["histogram"][0], 3.0);
    assert_eq!(
        body["data"]["result"][0]["histogram"][1]["count"], "5",
        "count as {PROMETHEUS_REFERENCE} renders it"
    );
    assert_eq!(
        body["data"]["result"][0]["histogram"][1]["sum"], "10",
        "sum as {PROMETHEUS_REFERENCE} renders it"
    );
    let bucket_counts = body["data"]["result"][0]["histogram"][1]["buckets"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|bucket| bucket[3].as_str())
        .collect::<Vec<_>>();
    assert!(
        bucket_counts.contains(&"2"),
        "bucket counts: {bucket_counts:?}"
    );
    assert!(
        bucket_counts.contains(&"3"),
        "bucket counts: {bucket_counts:?}"
    );
    observer.take("remote-write native histogram selector");
}

/// A statement that reads histograms and answers floats stays on the native route.
///
/// The output column follows the kind the tree's root answers, not the kind its scan carries:
/// `count_over_time`, `histogram_count`, `resets`, `changes` and `timestamp` all reduce a histogram
/// to a float, and an aggregate above one of them folds floats. Typing the column by the scan
/// declared a histogram column for a float answer, so every one of these shapes failed at execution
/// and the aggregate ones failed to plan. Each case below therefore pins three things at once: the
/// response is the legacy response, the fused node actually ran, and the value is the one the data
/// holds.
pub async fn test_remote_write_v2_histogram_float_prefix_native_route(store_type: StorageType) {
    let (observer, plugins) = NativeFusedObserver::install();
    let instance = native_promql_standalone(
        "remote_write_v2_histogram_float_prefix_native_route",
        store_type,
        0,
        plugins,
    )
    .await;
    let client = prom_client(&instance).await;

    let metric = "native_histogram_float_prefix";
    let mut request = remote_write_v2::request_with_labels_and_samples(
        vec![(prom_store::METRIC_NAME_LABEL, metric), ("job", "api")],
        vec![],
    );
    let name_ref = request
        .symbols
        .iter()
        .position(|s| s == prom_store::METRIC_NAME_LABEL)
        .unwrap() as u32;
    let metric_ref = request.symbols.iter().position(|s| s == metric).unwrap() as u32;
    let job_ref = request.symbols.iter().position(|s| s == "job").unwrap() as u32;
    let api_ref = request.symbols.iter().position(|s| s == "api").unwrap() as u32;
    // Two samples of one run: the second carries a larger count under the same start timestamp, so
    // the pair is a counter that never restarted. `resets` answers 0 rather than borrowing a reset
    // from the payload comparing unequal, which is `changes`.
    // `positive_deltas` are deltas between neighbouring buckets, so the bucket counts are their
    // running sums: `[2, 1]` holds 2 and 3, and the write checks the count against 5. A payload
    // whose buckets disagree with its count is rejected at the write, not at the query.
    let sample = |timestamp: i64, deltas: Vec<i64>, count: u64, sum: f64| Histogram {
        count: Some(Count::CountInt(count)),
        sum,
        schema: 1,
        positive_spans: vec![BucketSpan {
            offset: 0,
            length: deltas.len() as u32,
        }],
        positive_deltas: deltas,
        // `CounterResetHint::NotCounterReset`
        reset_hint: 2,
        start_timestamp: 1500,
        timestamp,
        ..Default::default()
    };
    request.timeseries.push(RemoteWriteV2TimeSeries {
        labels_refs: vec![name_ref, metric_ref, job_ref, api_ref],
        histograms: vec![
            sample(2_000, vec![2, 1], 5, 10.0),
            sample(4_000, vec![4, 2], 10, 20.0),
        ],
        ..Default::default()
    });
    let payload = prom_store::snappy_compress(&request.encode_to_vec()).unwrap();
    let written = client
        .post("/v1/prometheus/write")
        .header("Content-Encoding", "snappy")
        .header(
            "Content-Type",
            "application/x-protobuf;proto=io.prometheus.write.v2.Request",
        )
        .body(payload)
        .send()
        .await;
    let status = written.status();
    let body = written.text().await;
    assert_eq!(status, StatusCode::NO_CONTENT, "write rejected: {body}");

    // Every query here transforms the value (a range function counts, resets, changes or reads a
    // timestamp; `sum` aggregates), and Prometheus drops the metric name for all of them. The
    // existing route keeps the name of the series it read, so the routes differ in exactly that
    // label and nowhere else.
    for (query, encoded, expected, drops_name) in [
        (
            "histogram_count(h)",
            "histogram_count(native_histogram_float_prefix)",
            "10.0",
            true,
        ),
        (
            "count_over_time(h[1m])",
            "count_over_time(native_histogram_float_prefix%5B1m%5D)",
            "2.0",
            true,
        ),
        (
            "resets(h[2m])",
            "resets(native_histogram_float_prefix%5B2m%5D)",
            "0.0",
            true,
        ),
        (
            "changes(h[2m])",
            "changes(native_histogram_float_prefix%5B2m%5D)",
            "1.0",
            true,
        ),
        (
            "timestamp(h)",
            "timestamp(native_histogram_float_prefix)",
            "4.0",
            true,
        ),
        (
            "sum by (job)(resets(h[2m]))",
            "sum%20by%20(job)(resets(native_histogram_float_prefix%5B2m%5D))",
            "0.0",
            true,
        ),
    ] {
        let url = format!("/v1/prometheus/api/v1/query?query={encoded}&time=4");
        observer.clear();
        let native = client
            .get(&url)
            .header("x-greptime-hints", "query.experimental_native_promql=true")
            .send()
            .await;
        assert_eq!(native.status(), StatusCode::OK, "{query} failed natively");
        let native: Value = native.json().await;
        // The fixture turns the native route on by default, so ask for the existing one
        // explicitly: without the hint this request would run the native plan a second time
        // and `take_all` would collect both runs.
        let legacy = client
            .get(&url)
            .header("x-greptime-hints", "query.experimental_native_promql=false")
            .send()
            .await;
        assert_eq!(legacy.status(), StatusCode::OK, "{query} failed legacy");
        let legacy: Value = legacy.json().await;
        if drops_name {
            // The name is gone from the answer Prometheus gives, so the routes differ in exactly
            // that label: the existing route keeps the name of the series it read.
            assert_eq!(
                native["data"]["result"][0]["metric"].get("__name__"),
                None,
                "{query}: a transforming function drops the name: {native}"
            );
            let mut stripped = legacy.clone();
            for series in stripped["data"]["result"].as_array_mut().unwrap() {
                series["metric"].as_object_mut().unwrap().remove("__name__");
            }
            assert_eq!(
                native["data"]["result"], stripped["data"]["result"],
                "{query}: the native answer differs from the legacy one"
            );
        } else {
            assert_eq!(
                native["data"]["result"], legacy["data"]["result"],
                "{query}: the native answer differs from the legacy one"
            );
        }
        assert_eq!(
            native["data"]["result"][0]["value"][1].as_str(),
            Some(expected),
            "{query}: {native}"
        );
        observer.take_all(query);
    }
}

/// `count` and `group` answer over histograms, through the route that folds them.
///
/// Prometheus counts every present sample whatever its type is and answers `1` for a non-empty
/// group, so neither reads a value. The witness writes two histogram samples of one series and
/// checks both answers against the existing plan's, so a native answer that dropped the histogram
/// samples - the shape a fold without the presence arm produces - cannot pass.
pub async fn test_remote_write_v2_histogram_count_and_group_native_route(store_type: StorageType) {
    let (observer, plugins) = NativeFusedObserver::install();
    let instance = native_promql_standalone(
        "remote_write_v2_histogram_count_and_group",
        store_type,
        0,
        plugins,
    )
    .await;
    let client = prom_client(&instance).await;

    let metric = "native_histogram_counted";
    let mut request = remote_write_v2::request_with_labels_and_samples(
        vec![(prom_store::METRIC_NAME_LABEL, metric), ("job", "api")],
        vec![],
    );
    let name_ref = request
        .symbols
        .iter()
        .position(|s| s == prom_store::METRIC_NAME_LABEL)
        .unwrap() as u32;
    let metric_ref = request.symbols.iter().position(|s| s == metric).unwrap() as u32;
    let job_ref = request.symbols.iter().position(|s| s == "job").unwrap() as u32;
    let api_ref = request.symbols.iter().position(|s| s == "api").unwrap() as u32;
    // One series, two samples: a count over it is one sample per grid point, whether or not the
    // second sample differs from the first.
    let sample = |timestamp: i64, count: u64| Histogram {
        count: Some(Count::CountInt(count)),
        sum: 2.0 * count as f64,
        schema: 1,
        positive_spans: vec![BucketSpan {
            offset: 0,
            length: 1,
        }],
        positive_deltas: vec![count as i64],
        reset_hint: 2,
        start_timestamp: 1_500,
        timestamp,
        ..Default::default()
    };
    request.timeseries.push(RemoteWriteV2TimeSeries {
        labels_refs: vec![name_ref, metric_ref, job_ref, api_ref],
        histograms: vec![sample(2_000, 4), sample(4_000, 8)],
        ..Default::default()
    });
    let payload = prom_store::snappy_compress(&request.encode_to_vec()).unwrap();
    let written = client
        .post("/v1/prometheus/write")
        .header("Content-Encoding", "snappy")
        .header(
            "Content-Type",
            "application/x-protobuf;proto=io.prometheus.write.v2.Request",
        )
        .body(payload)
        .send()
        .await;
    let status = written.status();
    let body = written.text().await;
    assert_eq!(status, StatusCode::NO_CONTENT, "write rejected: {body}");

    for (query, encoded, expected) in [
        ("count(h)", "count(native_histogram_counted)", "1.0"),
        ("group(h)", "group(native_histogram_counted)", "1.0"),
    ] {
        let url = format!("/v1/prometheus/api/v1/query?query={encoded}&time=4");
        observer.clear();
        let native = client
            .get(&url)
            .header("x-greptime-hints", "query.experimental_native_promql=true")
            .send()
            .await;
        assert_eq!(native.status(), StatusCode::OK, "{query} failed natively");
        let native: Value = native.json().await;
        // The fixture turns the native route on by default, so ask for the existing one
        // explicitly: without the hint this request would run the native plan a second time
        // and `take_all` would collect both runs.
        let legacy = client
            .get(&url)
            .header("x-greptime-hints", "query.experimental_native_promql=false")
            .send()
            .await;
        assert_eq!(legacy.status(), StatusCode::OK, "{query} failed legacy");
        let legacy: Value = legacy.json().await;
        assert_eq!(
            native["data"]["result"], legacy["data"]["result"],
            "{query}: the native answer differs from the legacy one"
        );
        assert_eq!(
            native["data"]["result"][0]["value"][1].as_str(),
            Some(expected),
            "{query}: {native}"
        );
        observer.take_all(query);
    }

    // `min` reads a float value, so a group holding only histograms answers nothing - and says why:
    // Prometheus reports the samples it skipped instead of refusing the statement.
    let url = "/v1/prometheus/api/v1/query?query=min(native_histogram_counted)&time=4";
    observer.clear();
    let response = client
        .get(url)
        .header("x-greptime-hints", "query.experimental_native_promql=true")
        .send()
        .await;
    assert_eq!(response.status(), StatusCode::OK);
    let body: Value = response.json().await;
    assert_eq!(
        body["data"]["result"].as_array().map(Vec::len),
        Some(0),
        "a histogram-only group has no float to answer: {body}"
    );
    // The route has to have run before the annotation can exist: check that first, so a missing
    // info is read as an annotation problem and not as a fall back to the existing plan.
    observer.take_all("min(h)");
    let infos = body["infos"]
        .as_array()
        .unwrap_or_else(|| panic!("no infos in {body}"));
    assert!(
        infos.iter().any(|info| info
            .as_str()
            .is_some_and(|text| text.contains("ignored native histogram samples"))),
        "the skipped-sample info did not reach the response: {body}"
    );
}

/// `sum` over a native histogram answers every point of a range, not one point per run.
///
/// A split aggregate exports one state row per grid point and folds those rows elsewhere, and three
/// adjacent samples are where a row addressed by its run instead of by its point collapses: every
/// point of a run is written into the run's first row and the frame drops the rest, so the range
/// answers one point carrying the run's last count. The counts written here are 1, 2 and 3, so a
/// range answering 1, 2, 3 has one row per point and a range answering 3 alone has one row per run.
/// Every current fixture is a single point or an instant query, which is why none of them sees it.
pub async fn test_remote_write_v2_histogram_sum_over_range(store_type: StorageType) {
    let (observer, plugins) = NativeFusedObserver::install();
    let instance = native_promql_standalone(
        "remote_write_v2_histogram_sum_over_range",
        store_type,
        0,
        plugins,
    )
    .await;
    let client = prom_client(&instance).await;
    // Three adjacent samples of one series: the range below selects one of them per grid point, so
    // the aggregate folds a run of three and the split exports a state row for each.
    let metric = "native_histogram_range_sum";
    for (timestamp, count, sum) in [(1000, 1u64, 10.0), (2000, 2, 20.0), (3000, 3, 30.0)] {
        write_native_histogram(
            &client,
            &[(prom_store::METRIC_NAME_LABEL, metric), ("job", "api")],
            timestamp,
            count,
            sum,
        )
        .await;
    }
    observer.clear();
    let url = format!("/v1/prometheus/api/v1/query_range?query=sum({metric})&start=1&end=3&step=1");
    let response = client
        .get(&url)
        .header("x-greptime-hints", "query.experimental_native_promql=true")
        .send()
        .await;
    assert_eq!(
        response.status(),
        StatusCode::OK,
        "the range failed natively"
    );
    let body: Value = response.json().await;
    assert_eq!(body["data"]["resultType"], "matrix");
    let results = body["data"]["result"]
        .as_array()
        .unwrap_or_else(|| panic!("no result in {body}"));
    assert_eq!(results.len(), 1, "one group: {body}");
    let histograms = results[0]["histograms"]
        .as_array()
        .unwrap_or_else(|| panic!("no histograms in {body}"));
    // One histogram per grid point, in grid order: a run collapsed into its first row answers one.
    assert_eq!(
        histograms.len(),
        3,
        "the range answers every point of the run: {body}"
    );
    for (index, (count, sum)) in [("1", "10"), ("2", "20"), ("3", "30")]
        .into_iter()
        .enumerate()
    {
        assert_eq!(
            histograms[index][0].as_f64(),
            Some(1.0 + index as f64),
            "point {index} is its own timestamp: {body}"
        );
        assert_eq!(
            histograms[index][1]["count"].as_str(),
            Some(count),
            "point {index} answers the count of its own sample: {body}"
        );
        assert_eq!(
            histograms[index][1]["sum"].as_str(),
            Some(sum),
            "point {index} answers the sum of its own sample: {body}"
        );
    }
    // The answer came from the native route, which is the only one that exports this state.
    observer.take_all("sum over a range");
}

// Writes one native histogram sample: `count` observations totalling `sum`, in `schema`.
///
/// A custom-bucket histogram is one with `schema: CUSTOM_BUCKETS_SCHEMA`; its bucket counts are
/// spread the same way over the `custom_values` bounds. The deltas are increments, so the decoded
/// bucket counts are their running sums and the last one is the second half of `count`.
async fn write_native_histogram_sample(
    client: &TestClient,
    labels: &[(&str, &str)],
    schema: i32,
    custom_values: Vec<f64>,
    timestamp: i64,
    count: u64,
    sum: f64,
) {
    let mut request = remote_write_v2::request_with_labels_and_samples(labels.to_vec(), vec![]);
    let label_refs = labels
        .iter()
        .flat_map(|(name, value)| {
            let name_ref = request.symbols.iter().position(|s| s == name).unwrap() as u32;
            let value_ref = request.symbols.iter().position(|s| s == value).unwrap() as u32;
            [name_ref, value_ref]
        })
        .collect();
    let first = count / 2;
    let second = count - first;
    request.timeseries.push(RemoteWriteV2TimeSeries {
        labels_refs: label_refs,
        histograms: vec![Histogram {
            count: Some(Count::CountInt(count)),
            sum,
            schema,
            custom_values,
            positive_spans: vec![BucketSpan {
                offset: 0,
                length: 2,
            }],
            positive_deltas: vec![
                i64::try_from(first).expect("count fits a bucket delta"),
                i64::try_from(second - first).expect("count fits a bucket delta"),
            ],
            reset_hint: 2,
            timestamp,
            ..Default::default()
        }],
        ..Default::default()
    });
    let payload = prom_store::snappy_compress(&request.encode_to_vec()).unwrap();
    let response = client
        .post("/v1/prometheus/write")
        .header("Content-Encoding", "snappy")
        .header(
            "Content-Type",
            "application/x-protobuf;proto=io.prometheus.write.v2.Request",
        )
        .body(payload)
        .send()
        .await;
    let status = response.status();
    let body = response.text().await;
    assert_eq!(status, StatusCode::NO_CONTENT, "write rejected: {body}");
}

/// The fused node that publishes the statement's rows.
///
/// A split aggregate executes twice: the partial producer exports state frames, and the final
/// consumer above the series router answers the statement. Only the consumer answers the statement's
/// rows, so its schema is what tells the two apart.
///
/// `sum` and `avg` over native histograms answer a histogram (they add the payloads and the
/// counts), so the answer column is a column whose type is the native histogram value type. Its
/// name is the expression's now (`sum(some_metric)`), which is why the type and not the name
/// identifies it.
///
/// The two schemas are otherwise unrelated: a state frame's columns are `read_key`, `is_last`,
/// `time`, `fields`, `name` and `labels`, while the consumer's are the time index, the answer and
/// the tags. The producer does carry a histogram, but only inside its accumulator column: `fields`
/// types every state component in one struct, so the live histogram is a field of a list element
/// under `fields` rather than a column of that schema. This check therefore reads the schema's own
/// fields and never descends: the answer is a column of the rows the statement publishes, and
/// looking deeper would be reading the merge state instead of those rows.
fn answer_consumer(nodes: &[Arc<dyn ExecutionPlan>]) -> &Arc<dyn ExecutionPlan> {
    use datatypes::prelude::DataType;

    let histogram_type =
        common_query::native_histogram::native_histogram_value_type().as_arrow_type();
    let mut consumers = nodes.iter().filter(|node| {
        node.schema()
            .fields()
            .iter()
            .any(|field| field.data_type() == &histogram_type)
    });
    let consumer = consumers
        .next()
        .unwrap_or_else(|| panic!("no fused node answers a histogram column: {nodes:?}"));
    assert!(
        consumers.next().is_none(),
        "more than one fused node answers the histogram column: {nodes:?}"
    );
    consumer
}

/// One histogram answer's `count` and `sum`, read out of the Prometheus HTTP API's JSON.
fn histogram_fields(result: &Value) -> (f64, f64) {
    let histogram = &result["histogram"][1];
    let read = |field: &str| {
        let text = histogram[field]
            .as_str()
            .unwrap_or_else(|| panic!("no `{field}` in {result}"));
        text.parse::<f64>()
            .unwrap_or_else(|_| panic!("`{field}` is not a number in {result}"))
    };
    (read("count"), read("sum"))
}

/// Compares two `(count, sum)` pairs with a relative tolerance.
fn assert_histogram_fields_close(
    actual: (f64, f64),
    expected: (f64, f64),
    tolerance: f64,
    context: &str,
) {
    for (actual, expected, field) in [
        (actual.0, expected.0, "count"),
        (actual.1, expected.1, "sum"),
    ] {
        assert!(
            (actual - expected).abs() <= tolerance * expected.abs().max(1.0),
            "{context}: {field} {actual} differs from {expected}"
        );
    }
}

/// One Prometheus API answer's `data` object, with its series sorted by their labels so that two
/// routes' answers compare equal whatever order each returned them in.
async fn sorted_prom_query(
    client: &TestClient,
    endpoint: &str,
    query: &str,
    params: &str,
    hints: &str,
) -> Value {
    let response = client
        .get(&format!(
            "/v1/prometheus/api/v1/{endpoint}?query={}&{params}",
            encode(query)
        ))
        .header("x-greptime-hints", hints)
        .send()
        .await;
    assert_eq!(
        response.status(),
        StatusCode::OK,
        "`{query}` failed with {hints}"
    );
    let body: Value = response.json().await;
    let mut data = body["data"].clone();
    if matches!(
        body["data"]["resultType"].as_str(),
        Some("vector" | "matrix")
    ) && let Some(results) = data["result"].as_array_mut()
    {
        results.sort_by_key(|result| result["metric"].to_string());
    }
    data
}

/// The `(count, sum)` of every histogram an instant vector answer holds, in its order.
fn vector_histogram_fields(data: &Value) -> Vec<(f64, f64)> {
    data["result"]
        .as_array()
        .unwrap_or_else(|| panic!("no vector in {data}"))
        .iter()
        .map(histogram_fields)
        .collect()
}

/// `sum` and `avg` over native histograms run natively, and agree with the existing path on a
/// fixture whose arithmetic is well conditioned.
///
/// Decision 1 of the design lists homogeneous layouts with small integers as a case where the two
/// paths agree: they part widely only where the compensated sum matters (`1e16, 1, -1e16` and the
/// like), so `sum` is compared exactly. `avg` is compared with a tolerance, because the two divide
/// differently: v3.15 divides the sum by the sample count, while the existing path scales by the
/// reciprocal, which the fixture above makes visible as `12 * (1/3)` - one ulp below the `4` the
/// compensated divide answers. The native answer itself is still asserted exactly. The three series
/// deliberately carry two different exponential schemas, because resolution reduction is part of
/// the merge and must not disturb the scalar fields.
pub async fn test_remote_write_v2_histogram_sum_and_avg_native_route(store_type: StorageType) {
    let (observer, plugins) = NativeFusedObserver::install();
    let instance = native_promql_standalone(
        "remote_write_v2_histogram_sum_and_avg",
        store_type,
        0,
        plugins,
    )
    .await;
    let client = prom_client(&instance).await;

    let metric = "native_histogram_summed";
    for (job, schema, count, sum) in [("a", 1, 2, 1.0), ("b", 0, 4, 2.0), ("c", 1, 6, 3.0)] {
        write_native_histogram_sample(
            &client,
            &[(prom_store::METRIC_NAME_LABEL, metric), ("job", job)],
            schema,
            vec![],
            2_000,
            count,
            sum,
        )
        .await;
    }

    // `count` and `sum` add exactly: 2 + 4 + 6 observations totalling 1 + 2 + 3, and an average of
    // three samples divides both by three.
    for (query, encoded, expected) in [
        ("sum(h)", format!("sum({metric})"), (12.0, 6.0)),
        ("avg(h)", format!("avg({metric})"), (4.0, 2.0)),
    ] {
        let url = format!("/v1/prometheus/api/v1/query?query={encoded}&time=2");
        observer.clear();
        let native = client
            .get(&url)
            .header("x-greptime-hints", "query.experimental_native_promql=true")
            .send()
            .await;
        assert_eq!(native.status(), StatusCode::OK, "{query} failed natively");
        let native: Value = native.json().await;
        let results = native["data"]["result"]
            .as_array()
            .unwrap_or_else(|| panic!("no results in {native}"));
        assert_eq!(results.len(), 1, "{query}: one group: {native}");
        assert_eq!(
            histogram_fields(&results[0]),
            expected,
            "{query} answered the wrong histogram: {native}"
        );

        // The existing path answers the same histogram. It is compared with a tolerance rather than
        // exactly: it scales by the reciprocal where v3.15 divides, and on this fixture that is the
        // one-ulp difference `12 * (1/3) = 3.9999999999999996` against `12 / 3 = 4`.
        // The fixture turns the native route on by default, so ask for the existing one
        // explicitly: without the hint this request would run the native plan a second time
        // and `take_all` would collect both runs.
        let legacy = client
            .get(&url)
            .header("x-greptime-hints", "query.experimental_native_promql=false")
            .send()
            .await;
        assert_eq!(legacy.status(), StatusCode::OK, "{query} failed legacy");
        let legacy: Value = legacy.json().await;
        assert_histogram_fields_close(
            histogram_fields(&legacy["data"]["result"][0]),
            expected,
            1e-15,
            &format!("{query}: the existing path answered something else: {legacy}"),
        );

        // Both halves of the split executed: a partial producer that folds its own input and a final
        // consumer that merges the partials above the state router. The capture holds them once per
        // stage that ran the split, so the count is not pinned; what is asserted is that every node
        // is a fused stage of that split and that both halves are there - one alone would mean the
        // other stage fell back to the existing plan.
        let fused = observer.take_all(query);
        let described = describe_nodes(&fused);
        assert!(
            described
                .iter()
                .all(|node| node.contains(" partial") || node.contains(" final")),
            "{query}: a node of the capture is not one half of the split: {described:?}"
        );
        for half in [" partial", " final"] {
            assert!(
                described.iter().any(|node| node.contains(half)),
                "{query}: the split ran without its{half} half: {described:?}"
            );
        }
    }
}

/// A histogram average over several scan partitions answers what one partition answers.
///
/// The fixture is eight series worth of small integers, one flush each, so the scan hands the
/// producer several series batches and the query asks for four partitions. Nothing overflows and
/// every division is exact, so a merge that weighted its partitions differently from the single
/// execution would still have to reach the same numbers: `count` and `sum` are compared exactly.
pub async fn test_remote_write_v2_histogram_avg_native_partitions(store_type: StorageType) {
    let (observer, plugins) = NativeFusedObserver::install();
    let instance = native_promql_standalone(
        "remote_write_v2_histogram_avg_partitions",
        store_type,
        4,
        plugins,
    )
    .await;
    let client = prom_client(&instance).await;

    let metric = "native_histogram_averaged";
    for index in 0..8u64 {
        let job = format!("job{index}");
        let host = format!("host{index}");
        write_native_histogram_sample(
            &client,
            &[
                (prom_store::METRIC_NAME_LABEL, metric),
                ("job", &job),
                ("instance", &host),
            ],
            1,
            vec![],
            2_000,
            1 + index,
            2.0 * (1 + index) as f64,
        )
        .await;
        tests_integration::test_util::execute_sql(
            instance.fe_instance(),
            &format!("ADMIN FLUSH_TABLE('{metric}')"),
        )
        .await;
    }

    let url = format!("/v1/prometheus/api/v1/query?query=avg({metric})&time=2");
    observer.clear();
    let partitioned = client
        .get(&url)
        .header(
            "x-greptime-hints",
            "query.experimental_native_promql=true,query_parallelism=4",
        )
        .send()
        .await;
    assert_eq!(partitioned.status(), StatusCode::OK, "avg failed natively");
    let partitioned: Value = partitioned.json().await;
    let results = partitioned["data"]["result"]
        .as_array()
        .unwrap_or_else(|| panic!("no results in {partitioned}"));
    assert_eq!(results.len(), 1, "one group: {partitioned}");
    // Eight samples of 1..=8 observations totalling 2, 4, ... 16: the mean is 4.5 observations
    // summing to 9, and every step of it is exact in binary.
    assert_eq!(
        histogram_fields(&results[0]),
        (4.5, 9.0),
        "the partitioned average is wrong: {partitioned}"
    );
    let fused = observer.take_all("avg over partitions");
    // The producer runs once per partition that read rows, which is what makes this a merge and not
    // a single fold, so the figures this test reads are the partial stage's: it is the node whose
    // tree carries the fold before the state router, and it is the only node that reports them.
    let producer = fused
        .iter()
        .find(|node| describe_node(node).contains(" partial"))
        .expect("the split's partial producer");
    // The per-partition figures are the ones the node registered per partition, which is the view
    // `node_metric_set` reports; the node's own aggregated set sums them into one entry.
    let metrics = node_metric_set(producer);
    let mut partitions: BTreeMap<usize, usize> = BTreeMap::new();
    for metric in metrics.iter() {
        let Some(partition) = metric.partition() else {
            continue;
        };
        let MetricValue::Count { count, .. } = metric.value() else {
            continue;
        };
        if metric.value().name() == "native.root.output_values" {
            *partitions.entry(partition).or_insert(0usize) += count.value();
        }
    }
    assert_eq!(
        partitions.len(),
        4,
        "the statement asks for four partitions and the producer runs one per partition: {partitions:?}"
    );
    // Routing hashes each series' label set, so eight series over four partitions can legitimately
    // leave one of them empty, and on this fixture the flushes land on three of the four. What the
    // topology has to guarantee is that the fold is spread over more than one partition, since one
    // fold is what the merge has to be told apart from; that no series was lost is the answer
    // asserted above, which counts every one of them exactly once.
    let non_empty = partitions.values().filter(|count| **count > 0).count();
    assert!(
        non_empty >= 2,
        "the average folded in one partition, so nothing was merged: {partitions:?}"
    );

    // The same statement over the same data asking for one partition: the merge has to answer what
    // the single fold answers.
    observer.clear();
    let single = client
        .get(&url)
        .header(
            "x-greptime-hints",
            "query.experimental_native_promql=true,query_parallelism=1",
        )
        .send()
        .await;
    assert_eq!(single.status(), StatusCode::OK, "avg failed natively");
    let single: Value = single.json().await;
    assert_eq!(
        single["data"]["result"], partitioned["data"]["result"],
        "one partition and four answered differently"
    );
    assert_eq!(
        observer.take_all("avg over one partition").len(),
        2,
        "the single-partition query still runs the split"
    );
}

/// A native-histogram fold whose answer is finished above the fold runs natively.
///
/// Every statement here folds histograms and then does something else with the result: a second
/// aggregate, a histogram function, a ranking, `sort`, `scalar` or `absent`. The four series are
/// flushed one by one and read over four partitions, so the fold below has contributions from
/// several partitions. The expectations are Prometheus's: `sort`, `topk`, `min` and
/// `max_over_time` ignore histogram samples, and `scalar` of a vector without a float is `NaN`.
pub async fn test_remote_write_v2_histogram_fold_above_split_native_route(store_type: StorageType) {
    let (observer, plugins) = NativeFusedObserver::install();
    let instance = native_promql_standalone(
        "remote_write_v2_histogram_fold_above_split",
        store_type,
        4,
        plugins,
    )
    .await;
    let client = prom_client(&instance).await;

    // The series scan deals out batches round robin, and a batch read from one file can carry
    // several series. The default compaction merges the flushed files once the fourth lands, which
    // left every series in partition 0, so the physical table keeps one file per flush.
    tests_integration::test_util::execute_sql(
        instance.fe_instance(),
        "CREATE TABLE greptime_physical_table (greptime_timestamp TIMESTAMP(3) NOT NULL, \
         greptime_value DOUBLE NULL, TIME INDEX (greptime_timestamp)) ENGINE = metric \
         WITH ('physical_metric_table' = 'true', 'compaction.twcs.trigger_file_num' = '100')",
    )
    .await;
    let metric = "nh_seg";
    for (job, host, count, sum) in [
        ("a", "x", 2, 1.0),
        ("a", "y", 4, 2.0),
        ("b", "x", 6, 3.0),
        ("b", "y", 8, 4.0),
    ] {
        write_native_histogram_sample(
            &client,
            &[
                (prom_store::METRIC_NAME_LABEL, metric),
                ("job", job),
                ("instance", host),
            ],
            1,
            vec![],
            2_000,
            count,
            sum,
        )
        .await;
        tests_integration::test_util::execute_sql(
            instance.fe_instance(),
            &format!("ADMIN FLUSH_TABLE('{metric}')"),
        )
        .await;
    }

    let histograms = |fields: &[(f64, f64)]| Some(fields.to_vec());
    for (query, expected_histograms, expected_floats) in [
        (
            "sum(sum by (job) (nh_seg))",
            histograms(&[(20.0, 10.0)]),
            None,
        ),
        (
            "avg(sum by (job) (nh_seg))",
            histograms(&[(10.0, 5.0)]),
            None,
        ),
        ("count(sum by (job) (nh_seg))", None, Some(vec![2.0])),
        (
            r#"sum by (team) (label_replace(nh_seg, "team", "t-$1", "job", "(.*)"))"#,
            histograms(&[(6.0, 3.0), (14.0, 7.0)]),
            None,
        ),
        ("histogram_count(sum(nh_seg))", None, Some(vec![20.0])),
        ("histogram_sum(sum(nh_seg))", None, Some(vec![10.0])),
        ("histogram_quantile(0.5, sum(nh_seg))", None, None),
        ("histogram_fraction(0, 2, sum(nh_seg))", None, None),
        (
            "max_over_time(sum(nh_seg)[1s:1s])",
            None,
            Some(Vec::<f64>::new()),
        ),
        ("sort(sum by (job) (nh_seg))", None, Some(Vec::<f64>::new())),
        (
            "topk(1, sum by (job) (nh_seg))",
            None,
            Some(Vec::<f64>::new()),
        ),
        ("min(sum by (job) (nh_seg))", None, Some(Vec::<f64>::new())),
        ("absent(sum(nh_seg))", None, Some(Vec::<f64>::new())),
        ("scalar(sum(nh_seg))", None, None),
    ] {
        observer.clear();
        let native = sorted_prom_query(
            &client,
            "query",
            query,
            "time=2",
            "query.experimental_native_promql=true,query_parallelism=4",
        )
        .await;
        let described = describe_nodes(&observer.take_all(query));
        assert!(
            described.iter().any(|node| node
                .lines()
                .any(|line| line.trim_start().starts_with("Aggregate:"))),
            "`{query}` did not fold natively: {described:?}"
        );
        let legacy = sorted_prom_query(
            &client,
            "query",
            query,
            "time=2",
            "query.experimental_native_promql=false",
        )
        .await;
        assert_eq!(
            native, legacy,
            "`{query}`: native and existing answers differ"
        );
        if let Some(expected) = expected_histograms {
            assert_eq!(
                expected,
                vector_histogram_fields(&native),
                "`{query}`: {native}"
            );
        }
        if let Some(expected) = expected_floats {
            let values = native["result"]
                .as_array()
                .unwrap_or_else(|| panic!("`{query}`: no vector in {native}"))
                .iter()
                .map(|result| {
                    result["value"][1]
                        .as_str()
                        .and_then(|value| value.parse::<f64>().ok())
                        .unwrap_or_else(|| panic!("`{query}`: no float in {result}"))
                })
                .collect::<Vec<_>>();
            assert_eq!(expected, values, "`{query}`: {native}");
        }
    }
    // A single point reaches the producer in one scan batch, so its fold runs in one partition.
    // Giving each series a multi-point range in a separate compaction window leaves one file per
    // series, so the scan hands the producer several partitions to fold across.
    let query = "sum(sum by (job) (nh_seg))";
    let day_ms = 86_400_000_i64;
    for (index, (job, host, count, sum)) in [
        ("a", "x", 10_u64, 5.0),
        ("a", "y", 20, 10.0),
        ("b", "x", 30, 15.0),
        ("b", "y", 40, 20.0),
    ]
    .into_iter()
    .enumerate()
    {
        let window = (index as i64 + 1) * day_ms;
        for timestamp in [window, window + 1_800_000] {
            write_native_histogram_sample(
                &client,
                &[
                    (prom_store::METRIC_NAME_LABEL, metric),
                    ("job", job),
                    ("instance", host),
                ],
                1,
                vec![],
                timestamp,
                count,
                sum,
            )
            .await;
        }
        tests_integration::test_util::execute_sql(
            instance.fe_instance(),
            &format!("ADMIN FLUSH_TABLE('{metric}')"),
        )
        .await;
    }
    // The lookback reaches the first window's last point from the last window, without reaching
    // the old single point.
    let grid_start = 4 * 86_400 + 1_800 + 1;
    let params = format!(
        "start={grid_start}&end={}&step=1&lookback_delta=3d2h",
        grid_start + 2
    );
    observer.clear();
    let native = sorted_prom_query(
        &client,
        "query_range",
        query,
        &params,
        "query.experimental_native_promql=true,query_parallelism=4",
    )
    .await;
    let fused = observer.take_all(query);
    let producer = fused
        .iter()
        .find(|node| describe_node(node).contains("(output: series_frame)"))
        .unwrap_or_else(|| {
            panic!(
                "`{query}` ran no frame producer: {:?}",
                describe_nodes(&fused)
            )
        });
    let mut partitions: BTreeMap<usize, usize> = BTreeMap::new();
    for metric in node_metric_set(producer).iter() {
        let (Some(partition), MetricValue::Count { count, .. }) =
            (metric.partition(), metric.value())
        else {
            continue;
        };
        if metric.value().name() == "native.root.output_values" {
            *partitions.entry(partition).or_insert(0) += count.value();
        }
    }
    let non_empty = partitions.values().filter(|count| **count > 0).count();
    assert!(
        non_empty >= 2,
        "`{query}`: frames came from fewer than two partitions: {partitions:?}"
    );
    let legacy = sorted_prom_query(
        &client,
        "query_range",
        query,
        &params,
        "query.experimental_native_promql=false",
    )
    .await;
    assert_eq!(
        native, legacy,
        "`{query}` over the multi-point range: native and existing answers differ"
    );
    assert_eq!(
        native["resultType"], "matrix",
        "`{query}`: a range answers a matrix: {native}"
    );
    let results = native["result"]
        .as_array()
        .unwrap_or_else(|| panic!("`{query}`: no result in {native}"));
    assert_eq!(results.len(), 1, "`{query}` folds to one series: {native}");
    let histograms = results[0]["histograms"]
        .as_array()
        .unwrap_or_else(|| panic!("`{query}`: no histograms in {native}"));
    assert_eq!(
        histograms.len(),
        3,
        "`{query}` answers all three grid points: {native}"
    );
    // Each grid point sees the second point of every series: 10+20+30+40 observations totalling
    // 5+10+15+20.
    for (index, histogram) in histograms.iter().enumerate() {
        assert_eq!(
            histogram[0].as_f64(),
            Some(grid_start as f64 + index as f64),
            "`{query}`: grid point {index} in {native}"
        );
        assert_eq!(
            histogram[1]["count"].as_str(),
            Some("100"),
            "`{query}`: grid point {index} in {native}"
        );
        assert_eq!(
            histogram[1]["sum"].as_str(),
            Some("50"),
            "`{query}`: grid point {index} in {native}"
        );
    }
    let scalar = sorted_prom_query(
        &client,
        "query",
        "scalar(sum(nh_seg))",
        "time=2",
        "query.experimental_native_promql=true",
    )
    .await;
    assert_eq!(
        "NaN", scalar["result"][1],
        "a histogram is not a float: {scalar}"
    );
    // Rewriting `instance` away gives two series of each job one label set. Prometheus refuses
    // that before anything folds them, and both routes report the collision.
    let collapsed = r#"sum(label_replace(nh_seg, "instance", "z", "instance", ".*"))"#;
    for (hints, native) in [
        (
            "query.experimental_native_promql=true,query_parallelism=4",
            true,
        ),
        ("query.experimental_native_promql=false", false),
    ] {
        observer.clear();
        let response = client
            .get(&format!(
                "/v1/prometheus/api/v1/query?query={}&time=2",
                encode(collapsed)
            ))
            .header("x-greptime-hints", hints)
            .send()
            .await;
        let status = response.status();
        let body = response.text().await;
        assert!(
            status != StatusCode::OK
                && body.contains("vector cannot contain metrics with the same labelset"),
            "`{collapsed}` with {hints}: {status} {body}"
        );
        if native {
            assert_outer_sum_folded_natively(&observer.take_all(collapsed), collapsed);
        }
    }
    // The same folds over a range: every step folds all four series once.
    for query in ["sum(sum by (job) (nh_seg))", "histogram_count(sum(nh_seg))"] {
        observer.clear();
        let native = sorted_prom_query(
            &client,
            "query_range",
            query,
            "start=0&end=4&step=1",
            "query.experimental_native_promql=true,query_parallelism=4",
        )
        .await;
        assert_outer_sum_folded_natively(&observer.take_all(query), query);
        let legacy = sorted_prom_query(
            &client,
            "query_range",
            query,
            "start=0&end=4&step=1",
            "query.experimental_native_promql=false",
        )
        .await;
        assert_eq!(
            native, legacy,
            "`{query}` over a range: native and existing answers differ"
        );
        assert_eq!(
            Some(3),
            native["result"][0]["histograms"]
                .as_array()
                .or(native["result"][0]["values"].as_array())
                .map(Vec::len),
            "`{query}` answers steps 2, 3 and 4: {native}"
        );
    }
}

/// Asserts that the statement's outermost `sum` ran in a fused node, not only a fold below it.
fn assert_outer_sum_folded_natively(fused: &[Arc<dyn ExecutionPlan>], query: &str) {
    let described = describe_nodes(fused);
    assert!(
        described.iter().any(|node| node
            .lines()
            .any(|line| line.trim_start().starts_with("Aggregate: sum by [] "))),
        "`{query}` did not run its outer fold natively: {described:?}"
    );
}

/// A point whose samples disagree on their bucket layout is removed, and the response says why.
///
/// One series carries exponential buckets and the other custom ones, which no addition can merge.
/// Prometheus drops the point rather than the statement, so the group answers nothing and the
/// warning reaches the caller - from the node that merged the state, which is the only place the
/// outcome is final.
pub async fn test_remote_write_v2_histogram_sum_incompatible_layouts_warns(
    store_type: StorageType,
) {
    let (observer, plugins) = NativeFusedObserver::install();
    let instance = native_promql_standalone(
        "remote_write_v2_histogram_incompatible_layouts",
        store_type,
        0,
        plugins,
    )
    .await;
    let client = prom_client(&instance).await;

    let metric = "native_histogram_mixed_layouts";
    write_native_histogram_sample(
        &client,
        &[
            (prom_store::METRIC_NAME_LABEL, metric),
            ("job", "exponential"),
        ],
        1,
        vec![],
        2_000,
        2,
        1.0,
    )
    .await;
    write_native_histogram_sample(
        &client,
        &[(prom_store::METRIC_NAME_LABEL, metric), ("job", "custom")],
        -53,
        vec![1.0, 2.0],
        2_000,
        2,
        2.0,
    )
    .await;

    observer.clear();
    let response = client
        .get(&format!(
            "/v1/prometheus/api/v1/query?query=sum({metric})&time=2"
        ))
        .header("x-greptime-hints", "query.experimental_native_promql=true")
        .send()
        .await;
    assert_eq!(response.status(), StatusCode::OK, "the statement failed");
    let body: Value = response.json().await;
    assert_eq!(
        body["data"]["result"].as_array().map(Vec::len),
        Some(0),
        "a group whose layouts disagree has no histogram to answer: {body}"
    );
    // The route has to have run before the warning can exist, so it is checked first: a missing
    // warning is then read as an annotation problem and not as a fall back to the existing plan.
    let fused = observer.take_all("sum over mixed layouts");
    assert_eq!(
        fused.len(),
        2,
        "the split's partial and final nodes both execute: {fused:?}"
    );
    answer_consumer(&fused);
    let warnings = body["warnings"]
        .as_array()
        .unwrap_or_else(|| panic!("no warnings in {body}"));
    assert!(
        warnings.iter().any(|warning| warning
            .as_str()
            .is_some_and(|text| text.contains("incompatible native histogram layouts"))),
        "the removed point did not report its layout: {body}"
    );
}

/// `rate` and `increase` over a native histogram marked as OTLP delta temporality run natively and
/// answer what the existing path answers.
///
/// The existing path sums the window only for float samples; a native histogram is rated as a
/// counter whatever its marker says. So the marked series `job="d"` must answer the value the
/// existing path answers, which is what the unmarked series `job="c"` with the same samples
/// answers.
pub async fn test_remote_write_v2_histogram_delta_temporality_native_route(
    store_type: StorageType,
) {
    let (observer, plugins) = NativeFusedObserver::install();
    let instance = native_promql_standalone(
        "remote_write_v2_histogram_delta_temporality",
        store_type,
        0,
        plugins,
    )
    .await;
    let client = prom_client(&instance).await;

    let metric = "nh_delta";
    for (timestamp, count, sum) in [(1_000, 2, 1.0), (31_000, 6, 3.0), (61_000, 10, 5.0)] {
        write_native_histogram_sample(
            &client,
            &[
                (prom_store::METRIC_NAME_LABEL, metric),
                ("job", "d"),
                (
                    OTLP_AGGREGATION_TEMPORALITY_LABEL,
                    GREPTIME_TEMPORALITY_DELTA,
                ),
            ],
            1,
            vec![],
            timestamp,
            count,
            sum,
        )
        .await;
        write_native_histogram_sample(
            &client,
            &[(prom_store::METRIC_NAME_LABEL, metric), ("job", "c")],
            1,
            vec![],
            timestamp,
            count,
            sum,
        )
        .await;
    }

    async fn query(client: &TestClient, promql: &str, native: bool) -> Value {
        let hints = format!("query.experimental_native_promql={native}");
        let response = client
            .get(&format!(
                "/v1/prometheus/api/v1/query?query={}&time=61",
                encode(promql)
            ))
            .header("x-greptime-hints", &hints)
            .send()
            .await;
        assert_eq!(
            response.status(),
            StatusCode::OK,
            "`{promql}` failed with {hints}"
        );
        let body: Value = response.json().await;
        body["data"]["result"].clone()
    }
    for template in [
        "rate(nh_delta{job=\"JOB\"}[1m])",
        "increase(nh_delta{job=\"JOB\"}[2m])",
        "histogram_count(increase(nh_delta{job=\"JOB\"}[2m]))",
        "sum(rate(nh_delta{job=\"JOB\"}[2m]))",
        "rate((nh_delta{job=\"JOB\"})[1m:30s])",
    ] {
        let marked = template.replace("JOB", "d");
        observer.clear();
        let native = query(&client, &marked, true).await;
        observer.take_all(&marked);
        let legacy = query(&client, &marked, false).await;
        assert_eq!(
            1,
            native.as_array().map_or(0, Vec::len),
            "`{marked}` answers one series: {native}"
        );
        let value = |result: &Value| {
            let sample = &result[0];
            if sample["histogram"].is_null() {
                sample["value"][1].clone()
            } else {
                sample["histogram"][1].clone()
            }
        };
        // Values only: the existing path keeps `__name__` on a native histogram `rate`, which
        // Prometheus drops, as this route does.
        assert_eq!(
            value(&legacy),
            value(&native),
            "`{marked}`: native and existing answers differ: {native} vs {legacy}"
        );
        assert!(
            native[0]["metric"].get("__name__").is_none(),
            "`{marked}` drops the metric name: {native}"
        );
        let cumulative = query(&client, &template.replace("JOB", "c"), true).await;
        assert_eq!(
            value(&cumulative),
            value(&native),
            "`{marked}` answers what the unmarked series does: {native} vs {cumulative}"
        );
    }
}

/// A tree that reads several native-histogram metrics and folds or reduces what it pairs runs
/// natively and answers what the existing path answers.
///
/// The fold reads histograms that only exist once both inputs are paired, and it runs once above
/// every operand's frame. The series are flushed one by one and read over four partitions. The
/// counts and sums are small integers in one schema, so both routes agree exactly;
/// `nh_right{job="c"}` has no partner, which `+` drops and `or` keeps.
pub async fn test_remote_write_v2_histogram_multi_input_aggregate_native_route(
    store_type: StorageType,
) {
    let (observer, plugins) = NativeFusedObserver::install();
    let instance = native_promql_standalone(
        "remote_write_v2_histogram_multi_input_aggregate",
        store_type,
        4,
        plugins,
    )
    .await;
    let client = prom_client(&instance).await;

    for (metric, job, count, sum) in [
        ("nh_left", "a", 2, 1.0),
        ("nh_left", "b", 4, 2.0),
        ("nh_right", "a", 6, 3.0),
        ("nh_right", "b", 8, 4.0),
        ("nh_right", "c", 10, 5.0),
    ] {
        write_native_histogram_sample(
            &client,
            &[
                (prom_store::METRIC_NAME_LABEL, metric),
                ("job", job),
                ("instance", "x"),
            ],
            1,
            vec![],
            2_000,
            count,
            sum,
        )
        .await;
        tests_integration::test_util::execute_sql(
            instance.fe_instance(),
            &format!("ADMIN FLUSH_TABLE('{metric}')"),
        )
        .await;
    }

    let histograms = |fields: &[(f64, f64)]| Some(fields.to_vec());
    for (query, expected_histograms, expected_floats) in [
        ("sum(nh_left + nh_right)", histograms(&[(20.0, 10.0)]), None),
        (
            "sum(nh_left + nh_right) * 2",
            histograms(&[(40.0, 20.0)]),
            None,
        ),
        (
            "nh_left + nh_right",
            histograms(&[(8.0, 4.0), (12.0, 6.0)]),
            None,
        ),
        ("sum(nh_left and nh_right)", histograms(&[(6.0, 3.0)]), None),
        (
            "sum by (job) (nh_left + nh_right)",
            histograms(&[(8.0, 4.0), (12.0, 6.0)]),
            None,
        ),
        ("avg(nh_left + nh_right)", histograms(&[(10.0, 5.0)]), None),
        (
            "sum without (instance) (nh_left or nh_right)",
            histograms(&[(2.0, 1.0), (4.0, 2.0), (10.0, 5.0)]),
            None,
        ),
        ("count(nh_left + nh_right)", None, Some(vec![2.0])),
        (
            "histogram_count(nh_left + nh_right)",
            None,
            Some(vec![8.0, 12.0]),
        ),
        (
            "histogram_count(sum(nh_left + nh_right))",
            None,
            Some(vec![20.0]),
        ),
    ] {
        observer.clear();
        let native = sorted_prom_query(
            &client,
            "query",
            query,
            "time=2",
            "query.experimental_native_promql=true,query_parallelism=4",
        )
        .await;
        // The pairing and everything above it ran natively, rather than a native pairing under an
        // aggregate or a function the existing path runs.
        let described = describe_nodes(&observer.take_all(query));
        let runs = |node: &str| {
            described.iter().any(|description| {
                description
                    .lines()
                    .any(|line| line.trim_start().starts_with(node))
            })
        };
        assert!(
            runs("Binary:") || runs("Set:"),
            "`{query}` did not pair natively: {described:?}"
        );
        let folds = ["sum", "avg", "count"]
            .iter()
            .any(|operator| query.starts_with(operator))
            || query.contains("(sum(");
        assert!(
            !folds || runs("Aggregate:"),
            "`{query}` left its fold to the existing plan: {described:?}"
        );
        assert!(
            !query.starts_with("histogram_count") || runs("Map:"),
            "`{query}` left `histogram_count` to the existing plan: {described:?}"
        );
        let legacy = sorted_prom_query(
            &client,
            "query",
            query,
            "time=2",
            "query.experimental_native_promql=false",
        )
        .await;
        assert_eq!(
            native, legacy,
            "`{query}`: native and existing answers differ"
        );
        if let Some(expected) = expected_histograms {
            assert_eq!(
                expected,
                vector_histogram_fields(&native),
                "`{query}`: {native}"
            );
        }
        if let Some(expected) = expected_floats {
            let values = native["result"]
                .as_array()
                .unwrap_or_else(|| panic!("`{query}`: no vector in {native}"))
                .iter()
                .map(|result| {
                    result["value"][1]
                        .as_str()
                        .and_then(|value| value.parse::<f64>().ok())
                        .unwrap_or_else(|| panic!("`{query}`: no float in {result}"))
                })
                .collect::<Vec<_>>();
            assert_eq!(expected, values, "`{query}`: {native}");
        }
    }

    // A bare `or` runs as one node over both metrics. Each sample keeps the metric name of the side
    // it came from, as Prometheus answers; the existing path names the right side's unmatched
    // series after the left metric, so the two routes are not compared here.
    let query = "nh_left or nh_right";
    observer.clear();
    let native = sorted_prom_query(
        &client,
        "query",
        query,
        "time=2",
        "query.experimental_native_promql=true,query_parallelism=4",
    )
    .await;
    observer.take_all(query);
    assert_eq!(
        vec![(2.0, 1.0), (4.0, 2.0), (10.0, 5.0)],
        vector_histogram_fields(&native),
        "`{query}`: {native}"
    );
    let names = native["result"]
        .as_array()
        .unwrap_or_else(|| panic!("`{query}`: no vector in {native}"))
        .iter()
        .map(|result| result["metric"]["__name__"].as_str().unwrap_or_default())
        .collect::<Vec<_>>();
    assert_eq!(
        vec!["nh_left", "nh_left", "nh_right"],
        names,
        "`{query}`: {native}"
    );
}

pub async fn test_prometheus_remote_write_v2_native_histogram(store_type: StorageType) {
    common_telemetry::init_default_ut_logging();
    // The engine-wide option stays off, so unhinted requests take the legacy route and only the
    // NaN loop hints the native one; the route observer proves which route each request ran on.
    let route = Arc::new(PromRouteObserver::default());
    let plugins = Plugins::default();
    plugins.insert::<PromQueryInterceptorRef<servers::error::Error>>(route.clone());
    let mut instance = tests_integration::standalone::GreptimeDbStandaloneBuilder::new(
        "prometheus_remote_write_v2_native_histogram",
    )
    .with_default_store_type(store_type)
    .with_plugin(plugins)
    .build()
    .await;
    let server = build_test_prom_server(instance.fe_instance().clone(), false, None)
        .with_greptime_config_options(instance.opts.datanode_options().to_toml().unwrap())
        .build();
    let client = TestClient::new(server.build(server.make_app()).unwrap()).await;

    let mut write_request = remote_write_v2::request_with_labels_and_samples(
        vec![
            (
                prom_store::METRIC_NAME_LABEL,
                "remote_write_v2_sample_seconds",
            ),
            ("job", "api"),
            ("instance", "localhost:9090"),
        ],
        vec![RemoteWriteV2Sample {
            value: 5.0,
            timestamp: 2500,
            start_timestamp: 0,
        }],
    );
    let name_ref = write_request
        .symbols
        .iter()
        .position(|symbol| symbol == prom_store::METRIC_NAME_LABEL)
        .unwrap() as u32;
    let job_ref = write_request
        .symbols
        .iter()
        .position(|symbol| symbol == "job")
        .unwrap() as u32;
    let api_ref = write_request
        .symbols
        .iter()
        .position(|symbol| symbol == "api")
        .unwrap() as u32;
    let instance_ref = write_request
        .symbols
        .iter()
        .position(|symbol| symbol == "instance")
        .unwrap() as u32;
    let localhost_ref = write_request
        .symbols
        .iter()
        .position(|symbol| symbol == "localhost:9090")
        .unwrap() as u32;
    let histogram_metric_ref = write_request.symbols.len() as u32;
    write_request
        .symbols
        .push("remote_write_v2_latency_seconds".to_string());
    write_request.timeseries.push(RemoteWriteV2TimeSeries {
        labels_refs: vec![
            name_ref,
            histogram_metric_ref,
            job_ref,
            api_ref,
            instance_ref,
            localhost_ref,
        ],
        histograms: vec![
            Histogram {
                count: Some(Count::CountInt(8)),
                sum: 10.0,
                schema: 1,
                zero_threshold: 0.001,
                zero_count: Some(ZeroCount::ZeroCountInt(1)),
                negative_spans: vec![BucketSpan {
                    offset: -2,
                    length: 1,
                }],
                negative_deltas: vec![1],
                positive_spans: vec![BucketSpan {
                    offset: 0,
                    length: 3,
                }],
                positive_deltas: vec![1, 2, -1],
                reset_hint: 2,
                timestamp: 3000,
                start_timestamp: 1500,
                ..Default::default()
            },
            Histogram {
                count: Some(Count::CountFloat(6.0)),
                sum: 20.0,
                schema: 2,
                zero_threshold: 0.002,
                zero_count: Some(ZeroCount::ZeroCountFloat(0.5)),
                positive_spans: vec![BucketSpan {
                    offset: 3,
                    length: 2,
                }],
                positive_counts: vec![2.0, 3.5],
                reset_hint: 3,
                timestamp: 4000,
                start_timestamp: 2500,
                ..Default::default()
            },
        ],
        ..Default::default()
    });
    let large = (1u64 << 53) + 1;
    write_request.timeseries[1].histograms.extend([
        Histogram {
            count: Some(Count::CountInt(large)),
            zero_count: Some(ZeroCount::ZeroCountInt(large)),
            timestamp: 5000,
            ..Default::default()
        },
        Histogram {
            count: Some(Count::CountInt(0)),
            sum: f64::from_bits(0x7ff0_0000_0000_0002),
            timestamp: 6000,
            ..Default::default()
        },
        Histogram {
            count: Some(Count::CountFloat(0.0)),
            sum: f64::from_bits(0x7ff8_0000_0000_0123),
            timestamp: 7000,
            ..Default::default()
        },
    ]);
    let serialized_request = write_request.encode_to_vec();
    let compressed_request =
        prom_store::snappy_compress(&serialized_request).expect("failed to encode snappy");

    let res = client
        .post("/v1/prometheus/write")
        .header("Content-Encoding", "snappy")
        .header(
            "Content-Type",
            "application/x-protobuf;proto=io.prometheus.write.v2.Request",
        )
        .body(compressed_request)
        .send()
        .await;
    assert_eq!(res.status(), StatusCode::NO_CONTENT);
    let headers = res.headers();
    assert_remote_write_v2_written_headers_with_histograms(&headers, "1", "5");
    assert!(res.text().await.is_empty());

    validate_data(
        "prometheus_remote_write_v2_native_histogram_sample_rows",
        &client,
        "select greptime_timestamp, greptime_value, job, instance from remote_write_v2_sample_seconds order by greptime_timestamp;",
        "[[2500,5.0,\"api\",\"localhost:9090\"]]",
    )
    .await;

    let histogram_sql = "select greptime_timestamp, greptime_native_histogram, job, instance from remote_write_v2_latency_seconds where greptime_timestamp < 5000::TIMESTAMP order by greptime_timestamp;";
    let histogram_rows = "[[3000,{\"count_f64\":null,\"count_i64\":8,\"custom_values\":[],\"negative_buckets_f64\":[],\"negative_buckets_i64\":[1],\"negative_span_lengths\":[1],\"negative_span_offsets\":[-2],\"positive_buckets_f64\":[],\"positive_buckets_i64\":[1,3,2],\"positive_span_lengths\":[3],\"positive_span_offsets\":[0],\"reset_hint\":2,\"schema\":1,\"start_timestamp\":1500,\"sum\":10.0,\"zero_count_f64\":null,\"zero_count_i64\":1,\"zero_threshold\":0.001},\"api\",\"localhost:9090\"],[4000,{\"count_f64\":6.0,\"count_i64\":null,\"custom_values\":[],\"negative_buckets_f64\":[],\"negative_buckets_i64\":[],\"negative_span_lengths\":[],\"negative_span_offsets\":[],\"positive_buckets_f64\":[2.0,3.5],\"positive_buckets_i64\":[],\"positive_span_lengths\":[2],\"positive_span_offsets\":[3],\"reset_hint\":3,\"schema\":2,\"start_timestamp\":2500,\"sum\":20.0,\"zero_count_f64\":0.5,\"zero_count_i64\":null,\"zero_threshold\":0.002},\"api\",\"localhost:9090\"]]";
    validate_data(
        "prometheus_remote_write_v2_native_histogram_rows",
        &client,
        histogram_sql,
        histogram_rows,
    )
    .await;

    // The raw sample carries a start timestamp of 1500, strictly inside the window `(0, 3000]` of
    // the requests below, and it is the window's only sample. A legacy `rate`/`increase` can only
    // answer such a window through that start timestamp: the whole sample is what the increase
    // since the synthetic zero measures, and `rate` is that over the window's seconds.
    for (query, count, sum) in [
        (
            "rate(remote_write_v2_latency_seconds[3s])",
            8.0 / 3.0,
            10.0 / 3.0,
        ),
        ("increase(remote_write_v2_latency_seconds[3s])", 8.0, 10.0),
    ] {
        let res = client
            .get(&format!(
                "/v1/prometheus/api/v1/query?query={}&time=3",
                encode(query)
            ))
            .send()
            .await;
        let status = res.status();
        let body: Value = res.json().await;
        assert_eq!(status, StatusCode::OK, "{query}: {body}");
        assert_eq!(body["data"]["resultType"], "vector", "{query}: {body}");
        assert_eq!(
            body["data"]["result"].as_array().map(Vec::len),
            Some(1),
            "{query}: {body}"
        );
        let histogram = &body["data"]["result"][0]["histogram"][1];
        let reported = |field: &str| -> f64 {
            histogram[field]
                .as_str()
                .unwrap_or_else(|| panic!("no histogram {field} in {body}"))
                .parse()
                .unwrap()
        };
        assert!(
            (reported("count") - count).abs() < 1e-12 && (reported("sum") - sum).abs() < 1e-12,
            "{query}: expected count {count} and sum {sum}, got {body}"
        );
        assert!(
            body.get("infos").is_none() && body.get("warnings").is_none(),
            "{query}: a counter histogram with a start timestamp has nothing to report: {body}"
        );
        assert!(
            !executes_fused_series(&route.take_plan()),
            "{query} did not run on the legacy route"
        );
    }

    // A NaN observation: the buckets hold nine of the count's ten observations and the sum is NaN,
    // which is how Prometheus marks the rest. Prometheus's NaN branch walks the buckets forward and
    // leaves the top bucket for the interpolation, so the half quantile reads 2^5 rather than the
    // 0.7711 the buckets' own rank gives - and the response has to say why.
    let nan_request = remote_write_v2::request_with_labels_and_histograms(
        vec![
            (
                prom_store::METRIC_NAME_LABEL,
                "remote_write_v2_nan_quantile",
            ),
            ("job", "api"),
        ],
        vec![Histogram {
            count: Some(Count::CountInt(10)),
            sum: f64::NAN,
            // A bucket's upper bound is 2^(index * 2^-schema), so schema 0 makes the two buckets
            // (0.5, 1] and (1, 2]; the deltas hold 8 and then 1.
            schema: 0,
            positive_spans: vec![BucketSpan {
                offset: 0,
                length: 2,
            }],
            positive_deltas: vec![8, -7],
            reset_hint: 2,
            timestamp: 3_000,
            ..Default::default()
        }],
    );
    let payload = prom_store::snappy_compress(&nan_request.encode_to_vec()).unwrap();
    let written = client
        .post("/v1/prometheus/write")
        .header("Content-Encoding", "snappy")
        .header(
            "Content-Type",
            "application/x-protobuf;proto=io.prometheus.write.v2.Request",
        )
        .body(payload)
        .send()
        .await;
    let status = written.status();
    let body = written.text().await;
    assert_eq!(status, StatusCode::NO_CONTENT, "write rejected: {body}");

    // The same NaN observation on a custom-bound histogram: custom bound [1] gives buckets of
    // 1 and 8 observations, so the rank 9.5 belongs to the +Inf bucket, whose lower bound answers 1
    // before the kernel checks the rank.
    let custom_request = remote_write_v2::request_with_labels_and_histograms(
        vec![
            (
                prom_store::METRIC_NAME_LABEL,
                "remote_write_v2_custom_nan_quantile",
            ),
            ("job", "api"),
        ],
        vec![Histogram {
            count: Some(Count::CountInt(10)),
            sum: f64::NAN,
            schema: common_query::native_histogram::CUSTOM_BUCKETS_SCHEMA,
            custom_values: vec![1.0],
            positive_spans: vec![BucketSpan {
                offset: 0,
                length: 2,
            }],
            // Increments: the two buckets hold 1 and then 8 observations.
            positive_deltas: vec![1, 7],
            reset_hint: 2,
            timestamp: 3_000,
            ..Default::default()
        }],
    );
    let custom_payload = prom_store::snappy_compress(&custom_request.encode_to_vec()).unwrap();
    let custom_written = client
        .post("/v1/prometheus/write")
        .header("Content-Encoding", "snappy")
        .header(
            "Content-Type",
            "application/x-protobuf;proto=io.prometheus.write.v2.Request",
        )
        .body(custom_payload)
        .send()
        .await;
    let status = custom_written.status();
    let body = custom_written.text().await;
    assert_eq!(status, StatusCode::NO_CONTENT, "write rejected: {body}");

    for (query, expected, info) in [
        (
            "histogram_quantile(0.5, remote_write_v2_nan_quantile)",
            "32.0",
            Some("input to histogram_quantile has NaN observations, result is skewed higher"),
        ),
        (
            "histogram_quantile(0.95, remote_write_v2_nan_quantile)",
            "NaN",
            Some("input to histogram_quantile has NaN observations, result is NaN"),
        ),
        (
            "histogram_fraction(0, 2, remote_write_v2_nan_quantile)",
            "0.9",
            Some(
                "input to histogram_fraction has NaN observations, which are excluded from all fractions",
            ),
        ),
        (
            "histogram_quantile(0.95, remote_write_v2_custom_nan_quantile)",
            "1.0",
            None,
        ),
    ] {
        let mut answers = Vec::new();
        for native in [false, true] {
            let mut request = client.get(&format!(
                "/v1/prometheus/api/v1/query?query={}&time=3",
                encode(query)
            ));
            if native {
                request =
                    request.header("x-greptime-hints", "query.experimental_native_promql=true");
            }
            let res = request.send().await;
            assert_eq!(res.status(), StatusCode::OK, "{query}: native={native}");
            let body: Value = res.json().await;
            assert_eq!(body["data"]["resultType"], "vector", "{query}: {body}");
            assert_eq!(
                body["data"]["result"][0]["value"][1], expected,
                "{query}: native={native}: {body}"
            );
            match info {
                Some(info) => assert_eq!(
                    body["infos"],
                    json!([info]),
                    "{query}: native={native}: {body}"
                ),
                None => assert!(
                    body.get("infos").is_none(),
                    "{query}: native={native}: finite custom-bound result has no NaN note: {body}"
                ),
            }
            assert_eq!(
                executes_fused_series(&route.take_plan()),
                native,
                "{query}: native={native} ran on the other route"
            );
            let mut data = body["data"].clone();
            data["result"][0]["metric"]
                .as_object_mut()
                .unwrap()
                .remove("__name__");
            answers.push(data);
        }
        assert_eq!(
            answers[0], answers[1],
            "{query}: the routes answer different vector data"
        );
    }

    for flushed in [false, true] {
        if flushed {
            flush_table(&client, "remote_write_v2_latency_seconds").await;
        }
        for accepted_response_types in [vec![], vec![0], vec![1, 0]] {
            let query = |name: &str| Query {
                start_timestamp_ms: 0,
                end_timestamp_ms: 10_000,
                matchers: vec![LabelMatcher {
                    name: prom_store::METRIC_NAME_LABEL.to_string(),
                    value: name.to_string(),
                    r#type: 0,
                }],
                ..Default::default()
            };
            let request = ReadRequest {
                queries: vec![
                    query("remote_write_v2_sample_seconds"),
                    query("missing_native_histogram"),
                    query("remote_write_v2_latency_seconds"),
                ],
                accepted_response_types,
            };
            let response = client
                .post("/v1/prometheus/read")
                .body(prom_store::snappy_compress(&request.encode_to_vec()).unwrap())
                .send()
                .await;
            assert_eq!(response.status(), StatusCode::OK);
            assert_eq!(response.headers()["content-type"], "application/x-protobuf");
            assert_eq!(response.headers()["content-encoding"], "snappy");
            let body = prom_store::snappy_decompress(&response.bytes().await).unwrap();
            let response = ReadResponse::decode(body.as_slice()).unwrap();
            assert_eq!(response.results.len(), 3);
            assert_eq!(
                response.results[0].timeseries[0].samples,
                vec![Sample {
                    value: 5.0,
                    timestamp: 2500
                }]
            );
            assert!(response.results[1].timeseries.is_empty());
            let series = &response.results[2].timeseries[0];
            assert!(series.samples.is_empty());
            assert_eq!(
                series
                    .histograms
                    .iter()
                    .map(|h| h.timestamp)
                    .collect::<Vec<_>>(),
                vec![3000, 4000, 5000, 6000, 7000]
            );
            assert_eq!(series.histograms[0].positive_deltas, vec![1, 2, -1]);
            assert_eq!(series.histograms[0].negative_deltas, vec![1]);
            assert_eq!(series.histograms[1].positive_counts, vec![2.0, 3.5]);
            assert_eq!(
                series.histograms[2].count,
                Some(api::prom_store::remote::histogram::Count::CountInt(large))
            );
            assert_eq!(
                series.histograms[2].zero_count,
                Some(api::prom_store::remote::histogram::ZeroCount::ZeroCountInt(
                    large
                ))
            );
            assert_eq!(series.histograms[3].sum.to_bits(), 0x7ff0_0000_0000_0002);
            assert_eq!(series.histograms[4].sum.to_bits(), 0x7ff8_0000_0000_0123);
        }
    }

    // The native histogram column is a struct of nested lists, so its SST
    // encoding differs from its memtable representation.
    flush_table(&client, "remote_write_v2_latency_seconds").await;
    validate_data(
        "prometheus_remote_write_v2_native_histogram_rows_after_flush",
        &client,
        histogram_sql,
        histogram_rows,
    )
    .await;

    let res = client
        .get("/v1/prometheus/api/v1/metadata?metric=remote_write_v2_latency_seconds")
        .send()
        .await;
    assert_eq!(res.status(), StatusCode::OK);
    let body = res.json::<PrometheusJsonResponse>().await;
    assert_eq!(
        serde_json::to_string_pretty(&body).unwrap(),
        r#"{
  "status": "success",
  "data": {
    "remote_write_v2_latency_seconds": [
      {
        "type": "histogram",
        "unit": "",
        "help": ""
      }
    ]
  }
}"#
    );

    let res = client
        .get("/v1/prometheus/api/v1/query?query=histogram_count(remote_write_v2_latency_seconds)&time=4")
        .send()
        .await;
    assert_eq!(res.status(), StatusCode::OK);
    let body = res.json::<PrometheusJsonResponse>().await;
    // Finite vector sample values use the HTTP response's ryu contract, so
    // integral f64 values retain their explicit `.0`; timestamps remain JSON numbers.
    assert_eq!(
        serde_json::to_string_pretty(&body).unwrap(),
        r#"{
  "status": "success",
  "data": {
    "resultType": "vector",
    "result": [
      {
        "metric": {
          "__name__": "remote_write_v2_latency_seconds",
          "instance": "localhost:9090",
          "job": "api"
        },
        "value": [
          4.0,
          "6.0"
        ]
      }
    ]
  }
}"#
    );

    let res = client
        .get("/v1/prometheus/api/v1/query?query=remote_write_v2_latency_seconds&time=4")
        .send()
        .await;
    assert_eq!(res.status(), StatusCode::OK);
    let body = res.json::<PrometheusJsonResponse>().await;
    assert_eq!(
        serde_json::to_string_pretty(&body).unwrap(),
        r#"{
  "status": "success",
  "data": {
    "resultType": "vector",
    "result": [
      {
        "metric": {
          "__name__": "remote_write_v2_latency_seconds",
          "instance": "localhost:9090",
          "job": "api"
        },
        "histogram": [
          4.0,
          {
            "count": "6",
            "sum": "20",
            "buckets": [
              [
                3,
                "-0.002",
                "0.002",
                "0.5"
              ],
              [
                0,
                "1.4142135623730951",
                "1.681792830507429",
                "2"
              ],
              [
                0,
                "1.681792830507429",
                "2",
                "3.5"
              ]
            ]
          }
        ]
      }
    ]
  }
}"#
    );

    let res = client
        .get("/v1/prometheus/api/v1/query_range?query=remote_write_v2_latency_seconds&start=3&end=4&step=1")
        .send()
        .await;
    assert_eq!(res.status(), StatusCode::OK);
    let body = res.json::<PrometheusJsonResponse>().await;
    assert_eq!(
        serde_json::to_string_pretty(&body).unwrap(),
        r#"{
  "status": "success",
  "data": {
    "resultType": "matrix",
    "result": [
      {
        "metric": {
          "__name__": "remote_write_v2_latency_seconds",
          "instance": "localhost:9090",
          "job": "api"
        },
        "histograms": [
          [
            3.0,
            {
              "count": "8",
              "sum": "10",
              "buckets": [
                [
                  1,
                  "-0.5",
                  "-0.3535533905932738",
                  "1"
                ],
                [
                  3,
                  "-0.001",
                  "0.001",
                  "1"
                ],
                [
                  0,
                  "0.7071067811865476",
                  "1",
                  "1"
                ],
                [
                  0,
                  "1",
                  "1.4142135623730951",
                  "3"
                ],
                [
                  0,
                  "1.4142135623730951",
                  "2",
                  "2"
                ]
              ]
            }
          ],
          [
            4.0,
            {
              "count": "6",
              "sum": "20",
              "buckets": [
                [
                  3,
                  "-0.002",
                  "0.002",
                  "0.5"
                ],
                [
                  0,
                  "1.4142135623730951",
                  "1.681792830507429",
                  "2"
                ],
                [
                  0,
                  "1.681792830507429",
                  "2",
                  "3.5"
                ]
              ]
            }
          ]
        ]
      }
    ]
  }
}"#
    );

    validate_data(
        "prometheus_remote_write_v2_native_histogram_table_created",
        &client,
        "select count(*) from information_schema.tables where table_name = 'remote_write_v2_latency_seconds';",
        "[[1]]",
    )
    .await;

    validate_data(
        "prometheus_remote_write_v2_native_histogram_suffix_table_not_created",
        &client,
        "select count(*) from information_schema.tables where table_name = 'remote_write_v2_latency_seconds_native_histogram';",
        "[[0]]",
    )
    .await;

    instance.guard.remove_all().await;
}

#[apply(both_deployment_cases)]
async fn test_prometheus_remote_write_batched_skip_wal(distributed: bool) {
    check_prometheus_remote_write_batched_skip_wal(distributed, false).await;
}

#[apply(both_deployment_cases)]
async fn test_prometheus_remote_write_v2_batched_skip_wal(distributed: bool) {
    check_prometheus_remote_write_batched_skip_wal(distributed, true).await;
}

async fn check_prometheus_remote_write_batched_skip_wal(distributed: bool, v2: bool) {
    common_telemetry::init_default_ut_logging();
    let mut instance =
        MockInstanceImpl::new(&format!("prom_bulk_skip_wal_v2_{v2}"), distributed).await;
    let server = build_test_prom_server(instance.frontend(), true, None).build();
    let client = TestClient::new(server.build(server.make_app()).unwrap()).await;

    write_prometheus_skip_wal_sample(&client, v2, 1000, None).await;
    wait_for_data(&client, "SELECT count(*) FROM wal_prom_bulk", "[[1]]").await;
    let mut before = instance.flush_and_snapshot_wal().await;
    // Reuse the same batcher across policy transitions to detect leaked policy.
    for (index, hint) in [None, Some("true"), Some("false"), None]
        .into_iter()
        .enumerate()
    {
        write_prometheus_skip_wal_sample(&client, v2, (index as i64 + 2) * 1000, hint).await;
        wait_for_data(
            &client,
            "SELECT count(*) FROM wal_prom_bulk",
            &format!("[[{}]]", index + 2),
        )
        .await;
        let after = instance.flush_and_snapshot_wal().await;
        assert_wal_delta(&before, &after, hint == Some("true"));
        before = after;
    }
    instance.shutdown().await;
}

async fn write_prometheus_skip_wal_sample(
    client: &TestClient,
    v2: bool,
    timestamp: i64,
    hint: Option<&str>,
) {
    let payload = if v2 {
        remote_write_v2::request_with_labels_and_samples(
            vec![(prom_store::METRIC_NAME_LABEL, "wal_prom_bulk")],
            vec![RemoteWriteV2Sample {
                value: 1.0,
                timestamp,
                start_timestamp: 0,
            }],
        )
        .encode_to_vec()
    } else {
        WriteRequest {
            timeseries: vec![TimeSeries {
                labels: vec![Label {
                    name: prom_store::METRIC_NAME_LABEL.to_string(),
                    value: "wal_prom_bulk".to_string(),
                }],
                samples: vec![Sample {
                    value: 1.0,
                    timestamp,
                }],
                ..Default::default()
            }],
            ..Default::default()
        }
        .encode_to_vec()
    };
    let mut request = client
        .post("/v1/prometheus/write")
        .header("Content-Encoding", "snappy")
        .body(prom_store::snappy_compress(&payload).unwrap());
    if v2 {
        request = request.header(
            "Content-Type",
            "application/x-protobuf;proto=io.prometheus.write.v2.Request",
        );
    }
    if let Some(hint) = hint {
        request = request.header("x-greptime-insert-skip-wal", hint);
    }
    assert_eq!(request.send().await.status(), StatusCode::NO_CONTENT);
}

/// Batched remote write against a logical table bound to a non-millisecond
/// physical table: the bulk guard must reject the destination (the bulk
/// encode only produces millisecond batches) and fall back to the ordinary
/// insert path, which converts the requests to the table's unit.
pub async fn test_prometheus_remote_write_batched_mixed_time_index_units(store_type: StorageType) {
    common_telemetry::init_default_ut_logging();
    let (app, mut guard) =
        setup_test_prom_app_with_frontend_batched(store_type, "prom_rw_batched_mixed_units").await;
    let client = TestClient::new(app).await;

    let res = client
        .get("/v1/sql?db=public&sql=CREATE TABLE phy_us (greptime_timestamp TIMESTAMP(6) NOT NULL, greptime_value DOUBLE NULL, TIME INDEX (greptime_timestamp)) ENGINE = metric WITH ('physical_metric_table' = 'true')")
        .send()
        .await;
    assert_eq!(res.status(), StatusCode::OK);

    let write = |metric: &str, value: f64, timestamp: i64| {
        let write_request = WriteRequest {
            timeseries: vec![TimeSeries {
                labels: vec![
                    Label {
                        name: prom_store::METRIC_NAME_LABEL.to_string(),
                        value: metric.to_string(),
                    },
                    Label {
                        name: "job".to_string(),
                        value: "demo".to_string(),
                    },
                ],
                samples: vec![Sample { value, timestamp }],
                ..Default::default()
            }],
            ..Default::default()
        };
        prom_store::snappy_compress(&write_request.encode_to_vec()).unwrap()
    };

    // Create the logical table on the microsecond physical table. The bulk
    // path handles the microsecond selected physical table: the new table
    // is created on it and the samples are widened to its unit during
    // batch alignment.
    let res = client
        .post("/v1/prometheus/write?physical_table=phy_us")
        .header("Content-Encoding", "snappy")
        .body(write("us_metric", 2.5, 1500))
        .send()
        .await;
    assert_eq!(res.status(), StatusCode::NO_CONTENT);

    // Write the same existing table again while selecting the default
    // (millisecond) physical table: the destination is bound to another
    // physical table, so the bulk eligibility check must reject it and fall
    // back to the ordinary insert path — without the destination binding
    // check the bulk flush would write the rows through the selected
    // physical's regions, silently misplacing them.
    let res = client
        .post("/v1/prometheus/write")
        .header("Content-Encoding", "snappy")
        .body(write("us_metric", 3.5, 2000))
        .send()
        .await;
    assert_eq!(res.status(), StatusCode::NO_CONTENT);

    // Both samples are stored on the microsecond time index.
    validate_data(
        "prom_rw_batched_mixed_units",
        &client,
        "SELECT COUNT(*), MAX(greptime_value) FROM us_metric",
        "[[2,3.5]]",
    )
    .await;

    guard.remove_all().await;
}

pub async fn test_narthex_histogram_companion_manual_ddl(store_type: StorageType) {
    use api::v1::DdlRequest;
    use api::v1::ddl_request::Expr;
    use api::v1::greptime_request::Request;
    use operator::insert::{
        MetricPhysicalSchemaKind, build_metric_physical_create_table_expr_with_kind,
    };
    use servers::query_handler::grpc::GrpcQueryHandler;
    use table::table_reference::TableReference;
    use tests_integration::test_util::execute_sql;
    let mut instance =
        tests_integration::standalone::GreptimeDbStandaloneBuilder::new("nx_manual_ddl")
            .with_default_store_type(store_type)
            .with_auto_create_table(false)
            .build()
            .await;
    let frontend = instance.fe_instance();
    let client = prom_client(&instance).await;
    execute_sql(
        frontend,
        "CREATE TABLE manual_phy (greptime_timestamp TIMESTAMP(3) TIME INDEX, greptime_value DOUBLE)
         ENGINE=metric WITH ('physical_metric_table'='true', 'sst_format'='narthex')",
    ).await;
    let request = remote_write_v2::request_with_labels_and_histograms(
        vec![("__name__", "manual_latency")],
        vec![Histogram {
            timestamp: 3000,
            count: Some(Count::CountInt(1)),
            zero_count: Some(ZeroCount::ZeroCountInt(1)),
            ..Default::default()
        }],
    );
    let send = || {
        client
            .post("/v1/prometheus/write?physical_table=manual_phy")
            .header("Content-Encoding", "snappy")
            .header(
                "Content-Type",
                "application/x-protobuf;proto=io.prometheus.write.v2.Request",
            )
            .body(prom_store::snappy_compress(&request.encode_to_vec()).unwrap())
            .send()
    };
    let failed = send().await;
    assert!(!failed.status().is_success());
    let reason = failed.text().await;
    assert!(reason.contains("auto-create table is disabled"), "{reason}");
    let companion: &str = &metrics_native_histogram_table_name("manual_phy");
    assert!(
        frontend
            .catalog_manager()
            .table("greptime", "public", companion, None)
            .await
            .unwrap()
            .is_none()
    );
    for name in [companion, "manual_latency"] {
        let mut expr = build_metric_physical_create_table_expr_with_kind(
            &TableReference::full("greptime", "public", name),
            common_time::timestamp::TimeUnit::Millisecond,
            MetricPhysicalSchemaKind::NarthexHistogram,
        )
        .unwrap();
        if name != companion {
            expr.table_options.clear();
            expr.table_options
                .insert("on_physical_table".into(), companion.into());
        }
        GrpcQueryHandler::do_query(
            frontend.as_ref(),
            Request::Ddl(DdlRequest {
                expr: Some(Expr::CreateTable(expr)),
            }),
            session::context::QueryContext::arc(),
        )
        .await
        .unwrap();
    }
    let res = send().await;
    assert_eq!(StatusCode::NO_CONTENT, res.status(), "{}", res.text().await);
    validate_data(
        "manual histogram",
        &client,
        "select count(*) from manual_latency",
        "[[1]]",
    )
    .await;
    instance.guard.remove_all().await;
}

async fn write_companion(
    client: &TestClient,
    path: &str,
    metric: &str,
    scalar: Option<&str>,
    success: bool,
) {
    let mut request = remote_write_v2::request_with_labels_and_histograms(
        vec![("__name__", metric), ("bucket", "fast"), ("job", "api")],
        vec![Histogram {
            count: Some(Count::CountInt(2)),
            sum: 3.0,
            schema: 1,
            positive_spans: vec![BucketSpan {
                offset: 0,
                length: 1,
            }],
            positive_deltas: vec![2],
            timestamp: 3000,
            ..Default::default()
        }],
    );
    if let Some(scalar) = scalar {
        let index = request.symbols.len() as u32;
        request
            .symbols
            .extend([scalar.into(), "pod".into(), "west".into()]);
        request.timeseries.push(RemoteWriteV2TimeSeries {
            labels_refs: vec![1, index, 5, 6, index + 1, index + 2],
            samples: vec![RemoteWriteV2Sample {
                timestamp: 3000,
                value: 5.0,
                ..Default::default()
            }],
            ..Default::default()
        });
    }
    let res = client
        .post(path)
        .header("Content-Encoding", "snappy")
        .header(
            "Content-Type",
            "application/x-protobuf;proto=io.prometheus.write.v2.Request",
        )
        .body(prom_store::snappy_compress(&request.encode_to_vec()).unwrap())
        .send()
        .await;
    let status = res.status();
    let headers = res.headers();
    let body = res.text().await;
    assert_eq!(
        success,
        status == StatusCode::NO_CONTENT,
        "{metric}: {status} {body}"
    );
    assert_remote_write_v2_written_headers_with_histograms(
        &headers,
        if success && scalar.is_some() {
            "1"
        } else {
            "0"
        },
        if success { "1" } else { "0" },
    );
}

async fn assert_companion_table_count(
    client: &TestClient,
    schema: &str,
    name: &str,
    expected: &str,
) {
    validate_data(
        name,
        client,
        &format!("select count(*) from information_schema.tables where table_schema='{schema}' and table_name='{name}'"),
        expected,
    )
    .await;
}

async fn companion_client(
    store_type: StorageType,
    name: &str,
) -> (
    tests_integration::standalone::GreptimeDbStandalone,
    TestClient,
) {
    let instance = tests_integration::standalone::GreptimeDbStandaloneBuilder::new(name)
        .with_default_store_type(store_type)
        .build()
        .await;
    let server = tests_integration::test_util::build_test_prom_server_with_exemplars(
        instance.fe_instance().clone(),
        true,
        true,
        None,
    )
    .build();
    let client = TestClient::new(server.build(server.make_app()).unwrap()).await;
    (instance, client)
}

pub async fn test_narthex_companion_ignored_without_metric_engine(store_type: StorageType) {
    use std::sync::atomic::{AtomicUsize, Ordering};

    use servers::prom_remote_write::validation::PromValidationMode;
    use tests_integration::test_util::execute_sql;

    struct CountingPromInterceptor(AtomicUsize);

    impl servers::interceptor::PromStoreProtocolInterceptor for CountingPromInterceptor {
        type Error = servers::error::Error;

        fn pre_write(
            &self,
            _write_req: &RowInsertRequests,
            _ctx: QueryContextRef,
        ) -> servers::error::Result<()> {
            self.0.fetch_add(1, Ordering::Relaxed);
            Ok(())
        }

        fn pre_write_exemplars(
            &self,
            _exemplars: &operator::insert::ExemplarBatch,
            _ctx: QueryContextRef,
        ) -> servers::error::Result<()> {
            Ok(())
        }
    }

    struct DenyMetricWrite;

    impl auth::PermissionChecker for DenyMetricWrite {
        fn check_permission(
            &self,
            _: auth::UserInfoRef,
            _: auth::PermissionReq,
        ) -> auth::error::Result<auth::PermissionResp> {
            Ok(auth::PermissionResp::Allow)
        }

        fn uses_table_targets(&self) -> bool {
            true
        }

        fn check_permission_with_table_targets(
            &self,
            _: auth::UserInfoRef,
            req: auth::PermissionReq,
            targets: auth::PermissionTableTargets,
            _: Option<&str>,
        ) -> auth::error::Result<auth::PermissionResp> {
            let denied = matches!(
                req,
                auth::PermissionReq::Action(action) if action == auth::PROM_STORE_WRITE
            ) && match targets {
                auth::PermissionTableTargets::Unresolved => true,
                auth::PermissionTableTargets::Resolved(ref targets) => targets
                    .iter()
                    .any(|target| target.table == "denied_histogram"),
            };
            Ok(if denied {
                auth::PermissionResp::Reject
            } else {
                auth::PermissionResp::Allow
            })
        }
    }

    let interceptor = Arc::new(CountingPromInterceptor(AtomicUsize::new(0)));
    let plugins = Plugins::default();
    plugins.insert::<servers::interceptor::PromStoreProtocolInterceptorRef<servers::error::Error>>(
        interceptor.clone(),
    );
    plugins.insert::<auth::PermissionCheckerRef>(Arc::new(DenyMetricWrite));
    let mut instance = tests_integration::standalone::GreptimeDbStandaloneBuilder::new(
        "nx_companion_disabled_metric_engine",
    )
    .with_default_store_type(store_type)
    .with_plugin(plugins)
    .build()
    .await;
    let frontend = instance.fe_instance().clone();
    let companion: &str = &metrics_native_histogram_table_name("greptime_physical_table");
    for sql in [
        "CREATE TABLE greptime_physical_table \
         (greptime_timestamp TIMESTAMP(3) TIME INDEX, greptime_value DOUBLE) \
         ENGINE=metric WITH ('physical_metric_table'='true', 'sst_format'='narthex')",
        &format!("CREATE TABLE {companion} (ts TIMESTAMP(3) TIME INDEX, val DOUBLE)"),
    ] {
        execute_sql(&frontend, sql).await;
    }

    let server = HttpServerBuilder::new(HttpOptions::default())
        .with_sql_handler(frontend.clone())
        .with_prom_handler(
            frontend.clone(),
            Some(frontend),
            false,
            false,
            PromValidationMode::Strict,
            None,
        )
        .build();
    let client = TestClient::new(server.build(server.make_app()).unwrap()).await;

    // A mixed PRW v2 request without experimental_narthex must bypass Narthex
    // companion validation when prom_store.with_metric_engine = false, while
    // keeping pre_write interceptors and table permission checks active.
    write_companion(
        &client,
        "/v1/prometheus/write",
        "ordinary_histogram",
        Some("ordinary_scalar"),
        true,
    )
    .await;
    assert_eq!(interceptor.0.load(Ordering::Relaxed), 2);
    validate_data(
        "ordinary mito tables created",
        &client,
        "SELECT table_name, engine FROM information_schema.tables \
         WHERE table_schema = 'public' \
           AND table_name IN ('ordinary_histogram', 'ordinary_scalar') \
         ORDER BY table_name",
        "[[\"ordinary_histogram\",\"mito\"],[\"ordinary_scalar\",\"mito\"]]",
    )
    .await;
    validate_data(
        "ordinary histogram row written",
        &client,
        "SELECT COUNT(*) FROM ordinary_histogram",
        "[[1]]",
    )
    .await;
    validate_data(
        "ordinary scalar row written",
        &client,
        "SELECT COUNT(*) FROM ordinary_scalar",
        "[[1]]",
    )
    .await;
    validate_data(
        "colliding ordinary table untouched",
        &client,
        &format!("SELECT COUNT(*) FROM {companion}"),
        "[[0]]",
    )
    .await;

    // Table permission checks still run in ordinary mode.
    let denied = remote_write_v2::request_with_labels_and_histograms(
        vec![("__name__", "denied_histogram"), ("job", "api")],
        vec![Histogram {
            count: Some(Count::CountInt(2)),
            sum: 3.0,
            schema: 1,
            positive_spans: vec![BucketSpan {
                offset: 0,
                length: 1,
            }],
            positive_deltas: vec![2],
            timestamp: 3000,
            ..Default::default()
        }],
    );
    let res = client
        .post("/v1/prometheus/write")
        .header("Content-Encoding", "snappy")
        .header(
            "Content-Type",
            "application/x-protobuf;proto=io.prometheus.write.v2.Request",
        )
        .body(prom_store::snappy_compress(&denied.encode_to_vec()).unwrap())
        .send()
        .await;
    let status = res.status();
    let headers = res.headers();
    let body = res.text().await;
    assert_eq!(status, StatusCode::FORBIDDEN, "{body}");
    assert_remote_write_v2_written_headers_with_histograms(&headers, "0", "0");
    assert_eq!(interceptor.0.load(Ordering::Relaxed), 3);
    assert_companion_table_count(&client, "public", "denied_histogram", "[[0]]").await;

    instance.guard.remove_all().await;
}

pub async fn test_narthex_histogram_companion(store_type: StorageType) {
    let (mut instance, client) = companion_client(store_type, "narthex_histogram_companion").await;
    use tests_integration::test_util::execute_sql;

    let frontend = instance.fe_instance();
    let companion: &str = &metrics_native_histogram_table_name("first");
    let first = "/v1/prometheus/write?physical_table=first&experimental_narthex=true";
    write_companion(&client, first, "first_latency", None, true).await;
    assert_companion_table_count(&client, "public", "first", "[[0]]").await;
    assert_companion_table_count(&client, "public", companion, "[[1]]").await;
    let (status, fields) = get(
        &client,
        "/v1/prometheus/api/v1/label/__field__/values?experimental_narthex=true",
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{fields}");
    assert!(
        fields.contains("greptime_native_histogram") && !fields.contains("greptime_value"),
        "{fields}"
    );
    for label in ["__schema__", "__database__"] {
        let (status, body) = get(
            &client,
            &format!("/v1/prometheus/api/v1/label/{label}/values?experimental_narthex=true"),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{body}");
        assert_eq!(
            serde_json::from_str::<Value>(&body).unwrap()["data"],
            serde_json::json!(["public"])
        );
    }
    write_companion(
        &client,
        &format!("/v1/prometheus/write?physical_table={companion}"),
        "explicit_latency",
        None,
        true,
    )
    .await;

    prom_write(
        &client,
        first,
        vec![prom_series("first_float", &[], 2.0, 3000)],
    )
    .await;
    assert_companion_table_count(&client, "public", "first", "[[1]]").await;

    write_companion(&client, first, companion, None, false).await;
    write_companion(
        &client,
        &format!("/v1/prometheus/write?physical_table={companion}"),
        "explicit_latency",
        Some("invalid_float"),
        false,
    )
    .await;
    assert_companion_table_count(&client, "public", "invalid_float", "[[0]]").await;

    let companion: &str = &metrics_native_histogram_table_name("auto_phy");
    execute_sql(frontend, "CREATE DATABASE auto_db").await;
    prom_write(
        &client,
        "/v1/prometheus/write?db=auto_db&physical_table=auto_phy&experimental_narthex=true",
        vec![prom_series("auto_float", &[], 2.0, 3000)],
    )
    .await;
    assert_companion_table_count(&client, "auto_db", companion, "[[0]]").await;
    write_companion(
        &client,
        "/v1/prometheus/write?db=auto_db&physical_table=auto_phy",
        "auto_latency",
        None,
        true,
    )
    .await;
    assert_companion_table_count(&client, "auto_db", companion, "[[1]]").await;
    prom_write(
        &client,
        "/v1/prometheus/write?db=auto_db&physical_table=auto_phy_2&experimental_narthex=true",
        vec![prom_series("auto_float_2", &[], 2.0, 3000)],
    )
    .await;
    write_companion(
        &client,
        "/v1/prometheus/write?db=auto_db&physical_table=auto_phy_2",
        "auto_latency_2",
        None,
        true,
    )
    .await;
    for (metric, phy) in [
        ("auto_latency", "auto_phy"),
        ("auto_latency_2", "auto_phy_2"),
    ] {
        let table = frontend
            .catalog_manager()
            .table("greptime", "auto_db", metric, None)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            table.table_info().meta.options.extra_options["on_physical_table"],
            metrics_native_histogram_table_name(phy)
        );
    }
    let res = client
        .post("/v1/prometheus/write?db=auto_db&physical_table=auto_phy")
        .header("Content-Encoding", "snappy")
        .body(
            prom_store::snappy_compress(
                &WriteRequest {
                    timeseries: vec![prom_series("auto_latency", &[], 1.0, 4000)],
                    ..Default::default()
                }
                .encode_to_vec(),
            )
            .unwrap(),
        )
        .send()
        .await;
    assert!(res.status().is_client_error(), "{}", res.text().await);
    write_companion(
        &client,
        "/v1/prometheus/write?db=auto_db&physical_table=auto_phy",
        "auto_float",
        None,
        false,
    )
    .await;

    execute_sql(frontend, "CREATE DATABASE parquet_db").await;
    write_companion(
        &client,
        "/v1/prometheus/write?db=parquet_db&physical_table=parquet_phy",
        "parquet_latency",
        None,
        true,
    )
    .await;
    write_companion(
        &client,
        "/v1/prometheus/write?db=parquet_db&physical_table=parquet_phy",
        "second_latency",
        Some("parquet_cpu"),
        true,
    )
    .await;
    assert_companion_table_count(
        &client,
        "parquet_db",
        &metrics_native_histogram_table_name("parquet_phy"),
        "[[0]]",
    )
    .await;
    write_companion(
        &client,
        "/v1/prometheus/write?db=parquet_db&physical_table=parquet_phy&experimental_narthex=true",
        "conflict",
        None,
        false,
    )
    .await;

    for (physical, definition) in [
        ("occupied", "(ts TIMESTAMP TIME INDEX, v DOUBLE)"),
        (
            "legacy",
            "(greptime_timestamp TIMESTAMP TIME INDEX, greptime_value DOUBLE)
             ENGINE=metric WITH ('physical_metric_table'='true')",
        ),
        (
            "scalar",
            "(greptime_timestamp TIMESTAMP TIME INDEX, greptime_value DOUBLE)
             ENGINE=metric WITH ('physical_metric_table'='true', 'sst_format'='narthex')",
        ),
    ] {
        let db = format!("{physical}_db");
        execute_sql(frontend, &format!("CREATE DATABASE {db}")).await;
        execute_sql(
            frontend,
            &format!(
                "CREATE TABLE {db}.{} {definition}",
                metrics_native_histogram_table_name(physical)
            ),
        )
        .await;
        write_companion(
            &client,
            &format!(
                "/v1/prometheus/write?db={db}&physical_table={physical}&experimental_narthex=true"
            ),
            "blocked_latency",
            Some("blocked_cpu"),
            false,
        )
        .await;
        for name in [physical, "blocked_cpu", "blocked_latency"] {
            assert_companion_table_count(&client, &db, name, "[[0]]").await;
        }
    }

    instance.guard.remove_all().await;
}

async fn assert_batch_flushed(before: u64) {
    tokio::time::timeout(Duration::from_secs(5), async {
        while servers::metrics::FLUSH_TOTAL.get() <= before {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("expected scalar rows to flush through the logical batcher");
}

pub async fn test_narthex_histogram_companion_discovery(store_type: StorageType) {
    let (mut instance, client) =
        companion_client(store_type, "narthex_histogram_companion_discovery").await;
    write_companion(
        &client,
        "/v1/prometheus/write?physical_table=nx&experimental_narthex=true",
        "nx_latency",
        Some("nx_cpu"),
        true,
    )
    .await;
    let companion: &str = &metrics_native_histogram_table_name("nx");
    let path = "/v1/prometheus/write?physical_table=nx&experimental_narthex=true";
    let before = servers::metrics::FLUSH_TOTAL.get();
    write_companion(&client, path, "nx_latency", Some("nx_cpu"), true).await;
    assert_batch_flushed(before).await;
    write_companion(&client, path, "nx_size", Some("nx_mem"), true).await;
    // SQL SHOW CREATE cannot render a histogram-only Struct column.
    for (table, field) in [
        ("nx", "greptime_value"),
        (companion, "greptime_native_histogram"),
    ] {
        let info = instance
            .fe_instance()
            .catalog_manager()
            .table("greptime", "public", table, None)
            .await
            .unwrap()
            .unwrap()
            .table_info();
        assert!(info.meta.options.is_narthex_physical_table());
        assert_eq!(
            info.meta
                .field_column_names()
                .map(String::as_str)
                .collect::<Vec<_>>(),
            [field]
        );
        let root = std::path::Path::new(&instance.opts.storage.data_home).join("data");
        let parts = || {
            let mut parts = narthex_parts(&root, "series");
            parts.extend(narthex_parts(&root, "samples"));
            parts
        };
        let check_pruning = store_type == StorageType::File && table == companion;
        let previous = check_pruning.then(parts);
        for action in ["FLUSH_TABLE", "COMPACT_TABLE"] {
            tests_integration::test_util::execute_sql(
                instance.fe_instance(),
                &format!("ADMIN {action}('{table}')"),
            )
            .await;
        }
        if let Some(previous) = previous {
            // Make only the freshly flushed companion unavailable before the first reads.
            let companion = parts()
                .into_iter()
                .filter(|path| !previous.contains(path))
                .collect::<Vec<_>>();
            assert!(!companion.is_empty());
            let hidden = hide_narthex_parts(&companion);
            let (status, cpu) = get(
                &client,
                "/v1/prometheus/api/v1/query?query=nx_cpu&time=3&experimental_narthex=true",
            )
            .await;
            let (pod_status, pods) = get(
                &client,
                "/v1/prometheus/api/v1/label/pod/values?start=0&end=10&experimental_narthex=true",
            )
            .await;
            restore_narthex_parts(&hidden);
            assert_eq!(status, StatusCode::OK, "{cpu}");
            assert!(cpu.contains("nx_cpu"), "{cpu}");
            assert_eq!(pod_status, StatusCode::OK, "{pods}");
            assert!(pods.contains("west"), "{pods}");
        }
    }
    for (query, value) in [("nx_cpu", 5.0), ("histogram_count(nx_latency)", 2.0)] {
        let res = client
            .get(&format!("/v1/prometheus/api/v1/query?query={query}&time=3"))
            .header("x-greptime-hints", "query.experimental_native_promql=true")
            .send()
            .await;
        assert_eq!(res.status(), StatusCode::OK);
        let json: Value = res.json().await;
        assert_eq!(
            json["data"]["result"][0]["value"][1]
                .as_str()
                .and_then(|v| v.parse::<f64>().ok()),
            Some(value),
            "{json}"
        );
    }
    for (route, expected) in [
        ("labels", vec!["__name__", "bucket", "job", "pod"]),
        ("label/job/values", vec!["api"]),
        ("label/pod/values", vec!["west"]),
        ("label/bucket/values", vec!["fast"]),
        (
            "label/__name__/values",
            vec!["nx_cpu", "nx_latency", "nx_mem", "nx_size"],
        ),
        (
            "label/__field__/values",
            vec!["greptime_native_histogram", "greptime_value"],
        ),
        ("label/__schema__/values", vec!["public"]),
    ] {
        let path = format!(
            r#"/v1/prometheus/api/v1/{route}?match[]={{__name__=~"nx_.*"}}&start=0&end=10&experimental_narthex=true"#
        );
        let (status, body) = get(&client, &path).await;
        assert_eq!(status, StatusCode::OK, "{body}");
        let json: Value = serde_json::from_str(&body).unwrap();
        assert_eq!(json["data"], serde_json::json!(expected), "{route}: {body}");
    }
    let floats = ["nx_cpu", "nx_mem"];
    let histograms = ["nx_latency", "nx_size"];
    let all = ["nx_cpu", "nx_latency", "nx_mem", "nx_size"];
    for (selector, expected) in [
        (r#"{__name__=~"nx_.*"}"#, all.as_slice()),
        (r#"{__name__=~"nx_.*",pod="west"}"#, &floats),
        (r#"{__name__=~"nx_.*",pod!="west"}"#, &histograms),
        (r#"{__name__=~".*",job="api"}"#, &all),
    ] {
        let path = format!(
            "/v1/prometheus/api/v1/series?match[]={selector}&start=0&end=10&experimental_narthex=true"
        );
        let (status, body) = get(&client, &path).await;
        assert_eq!(status, StatusCode::OK, "{body}");
        let expected = expected
            .iter()
            .map(|name| {
                label_map(&[
                    ("__name__", name),
                    ("job", "api"),
                    if floats.contains(name) {
                        ("pod", "west")
                    } else {
                        ("bucket", "fast")
                    },
                ])
            })
            .collect::<Vec<_>>();
        assert_eq!(series_of(&body), expected, "{body}");
    }
    // A negative-only selector also matches the empty string and fails PromQL validation.
    let (status, body) = get(
        &client,
        r#"/v1/prometheus/api/v1/label/__name__/values?match[]={pod!="west"}&start=0&end=10"#,
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");
    assert!(body.contains("non-empty matcher"), "{body}");
    for (suffix, expected) in [
        (r#"?match[]={pod="west"}&start=0&end=10"#, floats.as_slice()),
        (
            r#"?match[]={job="api",pod!="west"}&start=0&end=10"#,
            &histograms,
        ),
        ("", &all),
    ] {
        let (status, body) = get(
            &client,
            &format!("/v1/prometheus/api/v1/label/__name__/values{suffix}"),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{body}");
        assert_eq!(
            serde_json::from_str::<Value>(&body).unwrap()["data"],
            serde_json::json!(expected),
            "{body}"
        );
    }
    let (status, body) = get(
        &client,
        r#"/v1/prometheus/api/v1/query?query={__name__=~"nx_.*"}&time=3"#,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let json: Value = serde_json::from_str(&body).unwrap();
    let mut names = json["data"]["result"]
        .as_array()
        .unwrap()
        .iter()
        .map(|r| r["metric"]["__name__"].as_str().unwrap())
        .collect::<Vec<_>>();
    names.sort_unstable();
    assert_eq!(names, all, "{body}");
    instance.guard.remove_all().await;
}

pub async fn test_narthex_histogram_companion_exemplars(store_type: StorageType) {
    let (mut instance, client) =
        companion_client(store_type, "narthex_histogram_companion_exemplars").await;
    prom_write(
        &client,
        "/v1/prometheus/write?physical_table=nx&experimental_narthex=true",
        vec![prom_series("seed", &[], 1.0, 3000)],
    )
    .await;
    let mut mixed = remote_write_v2::request_with_labels_and_histograms(
        vec![
            ("__name__", "pinned_latency"),
            ("__physical_table__", "nx"),
            ("job", "demo"),
        ],
        vec![Histogram {
            timestamp: 3000,
            count: Some(Count::CountInt(1)),
            zero_count: Some(ZeroCount::ZeroCountInt(1)),
            ..Default::default()
        }],
    );
    mixed.timeseries[0]
        .exemplars
        .push(api::greptime_proto::io::prometheus::write::v2::Exemplar {
            timestamp: 3000,
            value: 0.0,
            labels_refs: vec![],
        });
    let scalar = mixed.symbols.len() as u32;
    mixed.symbols.push("unpinned_load".into());
    mixed.timeseries.push(RemoteWriteV2TimeSeries {
        labels_refs: vec![1, scalar, 3, 4, 5, 6],
        exemplars: mixed.timeseries[0].exemplars.clone(),
        samples: vec![RemoteWriteV2Sample {
            timestamp: 3000,
            value: 1.0,
            ..Default::default()
        }],
        ..Default::default()
    });
    let response = client
        .post("/v1/prometheus/write")
        .header("Content-Encoding", "snappy")
        .header(
            "Content-Type",
            "application/x-protobuf;proto=io.prometheus.write.v2.Request",
        )
        .body(prom_store::snappy_compress(&mixed.encode_to_vec()).unwrap())
        .send()
        .await;
    assert_eq!(
        response.status(),
        StatusCode::NO_CONTENT,
        "{}",
        response.text().await
    );
    for kind in ["samples", "histograms", "exemplars"] {
        assert_eq!(
            response.headers()[format!("x-prometheus-remote-write-{kind}-written")],
            if kind == "exemplars" { "2" } else { "1" }
        );
    }
    let companion: &str = &metrics_native_histogram_table_name("nx");
    for (metric, physical) in [("unpinned_load", "nx"), ("pinned_latency", companion)] {
        let table = instance
            .fe_instance()
            .catalog_manager()
            .table("greptime", "public", metric, None)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            table.table_info().meta.options.extra_options["on_physical_table"],
            physical
        );
    }
    validate_data(
        "pinned histogram",
        &client,
        "select count(*) from nx_metrics_exemplar where greptime_metric='pinned_latency'",
        "[[1]]",
    )
    .await;

    instance.guard.remove_all().await;
}

pub async fn test_narthex_histogram_companion_otlp(store_type: StorageType) {
    let mut instance = tests_integration::standalone::GreptimeDbStandaloneBuilder::new(
        "narthex_histogram_companion_otlp",
    )
    .with_default_store_type(store_type)
    .with_otlp_store_exemplars(true)
    .with_logical_batcher(frontend::service_config::BatcherOptions {
        protocols: vec![servers::batcher::BatchingProtocol::Otlp],
        pending_rows_flush_interval: Duration::from_millis(20),
        ..Default::default()
    })
    .build()
    .await;
    instance
        .fe_instance()
        .init_logical_batcher(&instance.opts.frontend_options());
    assert!(instance.fe_instance().logical_batcher().is_some());
    let server = tests_integration::test_util::build_test_prom_server_with_exemplars(
        instance.fe_instance().clone(),
        true,
        true,
        None,
    )
    .with_logical_batching_protocols(vec![servers::batcher::BatchingProtocol::Otlp])
    .with_otlp_handler(instance.fe_instance().clone(), true)
    .build();
    let client = TestClient::new(server.build(server.make_app()).unwrap()).await;
    // OTLP has no experimental flag. Bootstrap the default float table via PRW.
    prom_write(
        &client,
        "/v1/prometheus/write?experimental_narthex=true",
        vec![prom_series("otlp_seed", &[], 1.0, 3000)],
    )
    .await;
    use opentelemetry_proto::tonic::metrics::v1::{
        AggregationTemporality, Exemplar, ExponentialHistogram, ExponentialHistogramDataPoint,
        Gauge, Metric, NumberDataPoint, ResourceMetrics, ScopeMetrics, exemplar, metric,
        number_data_point,
    };
    let histogram = |name: &str, pinned: bool| {
        let mut points = vec![ExponentialHistogramDataPoint {
            time_unix_nano: 3_000_000_000,
            count: 2,
            zero_count: 2,
            sum: Some(0.0),
            ..Default::default()
        }];
        if pinned {
            points[0].exemplars.push(Exemplar {
                time_unix_nano: 3_000_000_000,
                value: Some(exemplar::Value::AsDouble(0.0)),
                ..Default::default()
            });
        } else {
            points.push(ExponentialHistogramDataPoint {
                time_unix_nano: 4_000_000_000,
                scale: -5,
                ..Default::default()
            });
        }
        Metric {
            name: name.into(),
            data: Some(metric::Data::ExponentialHistogram(ExponentialHistogram {
                data_points: points,
                aggregation_temporality: AggregationTemporality::Cumulative as i32,
            })),
            ..Default::default()
        }
    };
    let gauge = Metric {
        name: "otlp_cpu".into(),
        data: Some(metric::Data::Gauge(Gauge {
            data_points: vec![NumberDataPoint {
                time_unix_nano: 3_000_000_000,
                value: Some(number_data_point::Value::AsDouble(4.0)),
                ..Default::default()
            }],
        })),
        ..Default::default()
    };
    let mut pinned_gauge = gauge.clone();
    pinned_gauge.name = "otlp_pinned_cpu".into();
    if let Some(metric::Data::Gauge(gauge)) = &mut pinned_gauge.data {
        gauge.data_points[0].exemplars.push(Exemplar {
            time_unix_nano: 3_000_000_000,
            value: Some(exemplar::Value::AsDouble(4.0)),
            ..Default::default()
        });
    }
    let metrics = ExportMetricsServiceRequest {
        resource_metrics: vec![ResourceMetrics {
            scope_metrics: vec![ScopeMetrics {
                metrics: vec![
                    gauge,
                    pinned_gauge,
                    histogram("otlp_seed", true),
                    histogram("otlp_latency", false),
                    histogram("otlp_pinned", true),
                ],
                ..Default::default()
            }],
            ..Default::default()
        }],
    };
    for _ in 0..2 {
        let before = servers::metrics::FLUSH_TOTAL.get();
        let res = client
            .post("/v1/otlp/v1/metrics")
            .header("Content-Type", "application/x-protobuf")
            .body(metrics.encode_to_vec())
            .send()
            .await;
        assert_eq!(StatusCode::OK, res.status());
        let rejected = ExportMetricsServiceResponse::decode(res.bytes().await)
            .unwrap()
            .partial_success
            .unwrap();
        assert_eq!(rejected.rejected_data_points, 2, "{rejected:?}");
        assert!(
            rejected.error_message.contains("otlp_seed")
                && rejected
                    .error_message
                    .contains("cannot mix native histogram"),
            "{rejected:?}"
        );
        assert_batch_flushed(before).await;
    }
    wait_for_data(&client, "select greptime_value from otlp_cpu", "[[4.0]]").await;
    validate_data(
        "otlp histogram",
        &client,
        "select count(*) from otlp_latency",
        "[[1]]",
    )
    .await;
    assert_companion_table_count(
        &client,
        "public",
        &metrics_native_histogram_table_name("greptime_physical_table"),
        "[[1]]",
    )
    .await;
    validate_data(
        "OTLP pinned histogram",
        &client,
        "select count(distinct greptime_metric),count(*) from greptime_physical_table_metrics_exemplar where greptime_metric in ('otlp_pinned','otlp_pinned_cpu')",
        "[[2,4]]",
    )
    .await;

    instance.guard.remove_all().await;
}

pub async fn test_narthex_histogram_companion_concurrent(store_type: StorageType) {
    let (mut instance, client) =
        companion_client(store_type, "narthex_histogram_companion_concurrent").await;
    let frontend = instance.fe_instance();
    for db in [
        "concurrent_db",
        "fresh_db",
        "formats_db",
        "contest_db",
        "kinds_db",
    ] {
        tests_integration::test_util::execute_sql(frontend, &format!("CREATE DATABASE {db}")).await;
    }
    // Start two writers together with distinct tag sets for the same missing logical table.
    let start = tokio::sync::Barrier::new(2);
    let concurrent = async |tag: &str| {
        let request = remote_write_v2::request_with_labels_and_histograms(
            vec![("__name__", "concurrent_latency"), (tag, "east")],
            vec![Histogram {
                count: Some(Count::CountInt(0)),
                timestamp: 3000,
                ..Default::default()
            }],
        );
        let body = prom_store::snappy_compress(&request.encode_to_vec()).unwrap();
        start.wait().await;
        let res = client
            .post("/v1/prometheus/write?db=concurrent_db&physical_table=concurrent&experimental_narthex=true")
            .header("Content-Encoding", "snappy")
            .header(
                "Content-Type",
                "application/x-protobuf;proto=io.prometheus.write.v2.Request",
            )
            .body(body)
            .send()
            .await;
        assert_eq!(res.status(), StatusCode::NO_CONTENT, "{}", res.text().await);
    };
    tokio::join!(concurrent("rack"), concurrent("zone"));
    validate_data(
        "merged histogram tags",
        &client,
        "select count(rack), count(zone) from concurrent_db.concurrent_latency",
        "[[1,1]]",
    )
    .await;
    assert_companion_table_count(&client, "concurrent_db", "concurrent", "[[0]]").await;

    assert_companion_table_count(
        &client,
        "concurrent_db",
        &metrics_native_histogram_table_name("concurrent"),
        "[[1]]",
    )
    .await;
    let client = prom_client(&instance).await;

    let race = async |physical: &str, name: &str, histogram: bool, explicit: bool| {
        let labels = vec![("__name__", name)];
        let request = if histogram {
            remote_write_v2::request_with_labels_and_histograms(
                labels,
                vec![Histogram {
                    count: Some(Count::CountInt(0)),
                    timestamp: 3000,
                    ..Default::default()
                }],
            )
        } else {
            remote_write_v2::request_with_labels_and_samples(
                labels,
                vec![RemoteWriteV2Sample {
                    value: 1.,
                    timestamp: 3000,
                    ..Default::default()
                }],
            )
        };
        let body = prom_store::snappy_compress(&request.encode_to_vec()).unwrap();
        let flag = if explicit {
            "&experimental_narthex=true"
        } else {
            ""
        };
        start.wait().await;
        let res = client
            .post(&format!(
                "/v1/prometheus/write?db={physical}_db&physical_table={physical}{flag}"
            ))
            .header("Content-Encoding", "snappy")
            .header(
                "Content-Type",
                "application/x-protobuf;proto=io.prometheus.write.v2.Request",
            )
            .body(body)
            .send()
            .await;
        (res.status(), res.text().await)
    };
    let info = async |db: &str, table: &str| {
        frontend
            .catalog_manager()
            .table("greptime", db, table, None)
            .await
            .unwrap()
            .unwrap()
            .table_info()
    };
    let (float, hist) = tokio::join!(
        race("fresh", "fresh_cpu", false, true),
        race("fresh", "fresh_latency", true, true)
    );
    assert_eq!(
        (float.0, hist.0),
        (StatusCode::NO_CONTENT, StatusCode::NO_CONTENT),
        "{float:?} {hist:?}"
    );
    for (metric, owner) in [
        ("fresh_cpu", "fresh"),
        (
            "fresh_latency",
            &metrics_native_histogram_table_name("fresh"),
        ),
    ] {
        assert_eq!(
            info("fresh_db", metric).await.meta.options.extra_options["on_physical_table"],
            owner
        );
    }
    let (auto, explicit) = tokio::join!(
        race("formats", "auto_cpu", false, false),
        race("formats", "explicit_cpu", false, true)
    );
    assert_eq!(auto.0, StatusCode::NO_CONTENT, "{auto:?}");
    if info("formats_db", "formats")
        .await
        .meta
        .options
        .is_narthex_physical_table()
    {
        assert_eq!(explicit.0, StatusCode::NO_CONTENT, "{explicit:?}");
    } else {
        assert!(explicit.0.is_client_error(), "{explicit:?}");
        assert_companion_table_count(&client, "formats_db", "explicit_cpu", "[[0]]").await;
    }
    let companion: &str = &metrics_native_histogram_table_name("contest");
    let (sql, ingest) = tokio::join!(
        async {
            start.wait().await;
            tests_integration::test_util::try_execute_sql(
                frontend,
                &format!("CREATE TABLE contest_db.{companion}(ts TIMESTAMP TIME INDEX,v DOUBLE)"),
            )
            .await
        },
        race("contest", "contest_latency", true, true)
    );
    assert_eq!(
        info("contest_db", companion)
            .await
            .meta
            .options
            .is_narthex_physical_table(),
        sql.is_err()
    );
    if sql.is_ok() {
        assert!(ingest.0.is_client_error(), "{ingest:?}");
        assert_companion_table_count(&client, "contest_db", "contest_latency", "[[0]]").await;
    } else {
        assert_eq!(ingest.0, StatusCode::NO_CONTENT, "{ingest:?}");
    }

    let (float, hist) = tokio::join!(
        race("kinds", "same_metric", false, true),
        race("kinds", "same_metric", true, true)
    );
    let companion: &str = &metrics_native_histogram_table_name("kinds");
    let (winner, loser, owner, unused) = if float.0 == StatusCode::NO_CONTENT {
        (float, hist, "kinds", companion)
    } else {
        (hist, float, companion, "kinds")
    };
    assert_eq!(winner.0, StatusCode::NO_CONTENT, "{winner:?}");
    assert!(loser.0.is_client_error(), "{loser:?}");
    assert!(
        loser
            .1
            .contains("cannot mix native histogram and float sample fields"),
        "{loser:?}"
    );
    assert_companion_table_count(&client, "kinds_db", "same_metric", "[[1]]").await;
    assert_eq!(
        info("kinds_db", "same_metric")
            .await
            .meta
            .options
            .extra_options["on_physical_table"],
        owner
    );
    // A leaked logical region would keep the losing physical table busy.
    tests_integration::test_util::execute_sql(
        frontend,
        &format!("DROP TABLE IF EXISTS kinds_db.{unused}"),
    )
    .await;

    instance.guard.remove_all().await;
}

pub async fn test_narthex_histogram_companion_admin(store_type: StorageType) {
    let (mut instance, client) =
        companion_client(store_type, "narthex_histogram_companion_admin").await;
    // Exercise retention and administrative operations in an isolated database.
    let frontend = instance.fe_instance();
    use tests_integration::test_util::{execute_sql, try_execute_sql};
    execute_sql(frontend,"CREATE TABLE retained (greptime_timestamp TIMESTAMP(6) TIME INDEX,greptime_value DOUBLE)
        ENGINE=metric WITH ('physical_metric_table'='true','sst_format'='narthex','ttl'='7d','compaction.type'='twcs','compaction.twcs.time_window'='2h','skip_wal'='true')").await;
    let instant = remote_write_v2::request_with_labels_and_histograms(
        vec![("__name__", "instant_latency")],
        vec![Histogram {
            timestamp: 3000,
            count: Some(Count::CountInt(0)),
            ..Default::default()
        }],
    );
    let res = client
        .post("/v1/prometheus/write?physical_table=retained")
        .header("Content-Encoding", "snappy")
        .header(
            "Content-Type",
            "application/x-protobuf;proto=io.prometheus.write.v2.Request",
        )
        .header("x-greptime-hints", "ttl=instant")
        .body(prom_store::snappy_compress(&instant.encode_to_vec()).unwrap())
        .send()
        .await;
    assert_eq!(res.status(), StatusCode::NO_CONTENT, "{}", res.text().await);
    let info = async |name: &str| {
        frontend
            .catalog_manager()
            .table("greptime", "public", name, None)
            .await
            .unwrap()
            .unwrap()
            .table_info()
    };
    assert!(info("instant_latency").await.is_ttl_instant_table());
    let base = info("retained").await;
    let companion = info(&metrics_native_histogram_table_name("retained")).await;
    assert_eq!(base.meta.options.ttl, companion.meta.options.ttl);
    assert!(companion.meta.options.skip_wal);
    assert_eq!(
        companion.meta.options.extra_options["compaction.twcs.time_window"],
        "2h"
    );
    assert_eq!(
        base.meta.schema.timestamp_column(),
        companion.meta.schema.timestamp_column()
    );
    execute_sql(frontend, "CREATE DATABASE nx_admin").await;
    write_companion(
        &client,
        "/v1/prometheus/write?db=nx_admin&physical_table=metrics&experimental_narthex=true",
        "admin_latency",
        Some("admin_cpu"),
        true,
    )
    .await;
    // Some build caches symlink target outside the standalone COPY sandbox.
    let destination = if common_test_util::find_workspace_path("target").is_symlink() {
        let parent = common_test_util::find_workspace_path("tests-integration/debug");
        std::fs::create_dir_all(&parent).unwrap();
        tempfile::Builder::new()
            .prefix("nx_admin_copy")
            .tempdir_in(parent)
            .unwrap()
    } else {
        tests_integration::test_util::create_local_file_test_dir("nx_admin_copy")
    };
    let uri = url::Url::from_directory_path(destination.path()).unwrap();
    execute_sql(
        frontend,
        &format!("COPY DATABASE nx_admin TO '{uri}' WITH (FORMAT='parquet')"),
    )
    .await;
    for name in ["admin_cpu", "admin_latency"] {
        assert!(destination.path().join(format!("{name}.parquet")).is_file());
    }
    execute_sql(frontend, "ALTER DATABASE nx_admin SET 'ttl' = '7d'").await;
    let schema = frontend
        .table_metadata_manager()
        .schema_manager()
        .get(common_meta::key::schema_name::SchemaNameKey::new(
            "greptime", "nx_admin",
        ))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(schema.ttl, Some(Duration::from_secs(7 * 86400).into()));
    let ttl = async |name: &str| {
        frontend
            .catalog_manager()
            .table("greptime", "nx_admin", name, None)
            .await
            .unwrap()
            .unwrap()
            .table_info()
            .meta
            .options
            .ttl
    };
    let companion: &str = &metrics_native_histogram_table_name("metrics");
    for table in ["metrics", companion] {
        assert_eq!(None, ttl(table).await);
    }
    execute_sql(frontend, "ALTER TABLE nx_admin.metrics SET 'ttl' = '2h'").await;
    assert_eq!(None, ttl(companion).await);
    execute_sql(
        frontend,
        &format!("ALTER TABLE nx_admin.{companion} SET 'ttl' = '4h'"),
    )
    .await;
    for (table, expected) in [("metrics", "2h"), (companion, "4h")] {
        assert_eq!(expected, ttl(table).await.unwrap().to_string());
        let error = try_execute_sql(frontend, &format!("DROP TABLE nx_admin.{table}"))
            .await
            .unwrap_err();
        assert!(format!("{error:?}").contains("logical"), "{error:?}");
    }
    execute_sql(frontend, "DROP TABLE nx_admin.admin_latency").await;
    execute_sql(frontend, &format!("DROP TABLE nx_admin.{companion}")).await;
    assert_eq!(ttl("metrics").await.unwrap().to_string(), "2h");
    execute_sql(frontend, "DROP DATABASE nx_admin").await;
    assert!(
        !frontend
            .catalog_manager()
            .schema_exists("greptime", "nx_admin", None)
            .await
            .unwrap()
    );
    instance.guard.remove_all().await;
}

pub async fn test_prometheus_remote_write_experimental_narthex(store_type: StorageType) {
    common_telemetry::init_default_ut_logging();
    // The batched app takes the bulk path for eligible writes; the other one
    // writes rows directly. Both must create and enforce Narthex storage.
    for batched in [false, true] {
        let name = format!("prom_rw_narthex_{batched}");
        let (app, mut guard) = if batched {
            setup_test_prom_app_with_frontend_batched(store_type, &name).await
        } else {
            setup_test_prom_app_with_frontend(store_type, &name).await
        };
        let client = TestClient::new(app).await;

        let write = |metric: &str| {
            let write_request = WriteRequest {
                timeseries: vec![TimeSeries {
                    labels: vec![
                        Label {
                            name: prom_store::METRIC_NAME_LABEL.to_string(),
                            value: metric.to_string(),
                        },
                        Label {
                            name: "job".to_string(),
                            value: "demo".to_string(),
                        },
                    ],
                    samples: vec![Sample {
                        value: 2.5,
                        timestamp: 1000,
                    }],
                    ..Default::default()
                }],
                ..Default::default()
            };
            prom_store::snappy_compress(&write_request.encode_to_vec()).unwrap()
        };
        let post = |path: &'static str, metric: &str| {
            client
                .post(path)
                .header("Content-Encoding", "snappy")
                .body(write(metric))
                .send()
        };

        let res = post(
            "/v1/prometheus/write?physical_table=nx_phy&experimental_narthex=true",
            "nx_metric",
        )
        .await;
        assert_eq!(res.status(), StatusCode::NO_CONTENT, "batched={batched}");
        // Only the URL parameter selects Narthex: a misspelled value is
        // rejected, and a hint with the same key is ignored.
        let res = post(
            "/v1/prometheus/write?physical_table=typo_phy&experimental_narthex=ture",
            "typo_metric",
        )
        .await;
        assert_eq!(res.status(), StatusCode::BAD_REQUEST);
        let res = client
            .post("/v1/prometheus/write?physical_table=hint_phy")
            .header("Content-Encoding", "snappy")
            .header("x-greptime-hints", "experimental_narthex=true")
            .body(write("hint_metric"))
            .send()
            .await;
        assert_eq!(res.status(), StatusCode::NO_CONTENT);
        let res = client
            .get("/v1/sql?sql=SHOW CREATE TABLE hint_phy")
            .send()
            .await;
        assert_eq!(res.status(), StatusCode::OK);
        let body = res.text().await;
        assert!(!body.contains("narthex"), "{body}");

        let res = client
            .get("/v1/sql?sql=SHOW CREATE TABLE nx_phy")
            .send()
            .await;
        assert_eq!(res.status(), StatusCode::OK);
        let body = res.text().await;
        assert!(body.contains("sst_format = 'narthex'"), "{body}");

        let res = client
            .get("/v1/prometheus/api/v1/query?query=nx_metric&time=1&experimental_narthex=true")
            .send()
            .await;
        assert_eq!(res.status(), StatusCode::OK);
        let body = res.text().await;
        assert!(body.contains(r#"[1.0,"2.5"]"#), "{body}");

        // A write without the parameter creates the default Parquet physical table.
        let res = post("/v1/prometheus/write", "pq_metric").await;
        assert_eq!(res.status(), StatusCode::NO_CONTENT);

        // The selected physical table is Parquet.
        let res = post(
            "/v1/prometheus/write?experimental_narthex=true",
            "new_metric",
        )
        .await;
        assert_eq!(res.status(), StatusCode::BAD_REQUEST, "batched={batched}");
        let body = res.text().await;
        assert!(
            body.contains("Physical table `greptime_physical_table` does not use Narthex storage"),
            "{body}"
        );

        // The destination already lives on the Parquet physical table.
        let res = post(
            "/v1/prometheus/write?physical_table=nx_phy&experimental_narthex=true",
            "pq_metric",
        )
        .await;
        assert_eq!(res.status(), StatusCode::BAD_REQUEST, "batched={batched}");

        validate_data(
            &name,
            &client,
            "SELECT table_name FROM information_schema.tables WHERE table_schema = 'public' AND table_name LIKE '%_metric' ORDER BY table_name",
            "[[\"hint_metric\"],[\"nx_metric\"],[\"pq_metric\"]]",
        )
        .await;
        validate_data(&name, &client, "SELECT COUNT(*) FROM pq_metric", "[[1]]").await;

        guard.remove_all().await;
    }
}

/// `pre_write` skips destinations that do not exist yet; one created on a
/// Parquet physical table before the write resolves it must still be rejected.
pub async fn test_prometheus_narthex_checks_resolved_destinations(store_type: StorageType) {
    use api::v1::value::ValueData;
    use api::v1::{ColumnDataType, ColumnSchema, Row, RowInsertRequest, Rows, SemanticType, Value};

    common_telemetry::init_default_ut_logging();
    let standalone =
        tests_integration::standalone::GreptimeDbStandaloneBuilder::new("prom_narthex_resolved")
            .with_default_store_type(store_type)
            .build()
            .await;
    let instance = standalone.fe_instance().clone();
    for sql in [
        "CREATE TABLE nx_phy (greptime_timestamp TIMESTAMP(3) TIME INDEX, greptime_value DOUBLE) \
         ENGINE=metric WITH ('physical_metric_table'='true', 'sst_format'='narthex')",
        "CREATE TABLE pq_phy (greptime_timestamp TIMESTAMP(3) TIME INDEX, greptime_value DOUBLE) \
         ENGINE=metric WITH ('physical_metric_table'='true')",
        "CREATE TABLE cpu (greptime_timestamp TIMESTAMP(3) TIME INDEX, greptime_value DOUBLE, \
         job STRING PRIMARY KEY) ENGINE=metric WITH ('on_physical_table'='pq_phy')",
    ] {
        tests_integration::test_util::execute_sql(&instance, sql).await;
    }

    let column = |name: &str, datatype: ColumnDataType, semantic_type: SemanticType| ColumnSchema {
        column_name: name.to_string(),
        datatype: datatype as i32,
        semantic_type: semantic_type as i32,
        ..Default::default()
    };
    let requests = RowInsertRequests {
        inserts: vec![RowInsertRequest {
            table_name: "cpu".to_string(),
            rows: Some(Rows {
                schema: vec![
                    column(
                        "greptime_timestamp",
                        ColumnDataType::TimestampMillisecond,
                        SemanticType::Timestamp,
                    ),
                    column(
                        "greptime_value",
                        ColumnDataType::Float64,
                        SemanticType::Field,
                    ),
                    column("job", ColumnDataType::String, SemanticType::Tag),
                ],
                rows: vec![Row {
                    values: vec![
                        Value {
                            value_data: Some(ValueData::TimestampMillisecondValue(1000)),
                        },
                        Value {
                            value_data: Some(ValueData::F64Value(1.0)),
                        },
                        Value {
                            value_data: Some(ValueData::StringValue("demo".to_string())),
                        },
                    ],
                }],
            }),
        }],
    };
    let ctx = session::context::QueryContextBuilder::default()
        .set_extension(
            session::hints::EXPERIMENTAL_NARTHEX_EXTENSION_KEY.to_string(),
            "true".to_string(),
        )
        .build()
        .into();
    let error = instance
        .handle_metric_row_inserts(requests, ctx, "nx_phy".to_string())
        .await
        .unwrap_err();
    let error = format!("{error:?}");
    assert!(
        error.contains("Physical table `pq_phy` does not use Narthex storage"),
        "{error}"
    );
}

fn prom_series(metric: &str, labels: &[(&str, &str)], value: f64, timestamp: i64) -> TimeSeries {
    let mut labels = labels
        .iter()
        .map(|(name, value)| Label {
            name: (*name).to_string(),
            value: (*value).to_string(),
        })
        .collect::<Vec<_>>();
    labels.push(Label {
        name: prom_store::METRIC_NAME_LABEL.to_string(),
        value: metric.to_string(),
    });
    TimeSeries {
        labels,
        samples: vec![Sample { value, timestamp }],
        ..Default::default()
    }
}

async fn prom_write(client: &TestClient, path: &str, timeseries: Vec<TimeSeries>) {
    let request = WriteRequest {
        timeseries,
        ..Default::default()
    };
    let res = client
        .post(path)
        .header("Content-Encoding", "snappy")
        .body(prom_store::snappy_compress(&request.encode_to_vec()).unwrap())
        .send()
        .await;
    assert_eq!(res.status(), StatusCode::NO_CONTENT);
}

async fn get(client: &TestClient, path: &str) -> (StatusCode, String) {
    let res = client.get(path).send().await;
    (res.status(), res.text().await)
}

async fn post_form(client: &TestClient, path: &str, form: &[(&str, &str)]) -> (StatusCode, String) {
    let res = client.post(path).form(&form).send().await;
    (res.status(), res.text().await)
}

fn series_of(body: &str) -> Vec<BTreeMap<String, String>> {
    let value = serde_json::from_str::<Value>(body).unwrap();
    assert_eq!(Some("success"), value["status"].as_str(), "{body}");
    let mut series =
        serde_json::from_value::<Vec<BTreeMap<String, String>>>(value["data"].clone()).unwrap();
    series.sort();
    series
}

fn label_map(labels: &[(&str, &str)]) -> BTreeMap<String, String> {
    labels
        .iter()
        .map(|(name, value)| (name.to_string(), value.to_string()))
        .collect()
}

pub async fn test_prometheus_labels_series_experimental_narthex(store_type: StorageType) {
    common_telemetry::init_default_ut_logging();
    let route = Arc::new(PromRouteObserver::default());
    let plugins = Plugins::default();
    plugins.insert::<PromQueryInterceptorRef<servers::error::Error>>(route.clone());
    let mut instance =
        tests_integration::standalone::GreptimeDbStandaloneBuilder::new("prom_narthex_labels")
            .with_default_store_type(store_type)
            .with_plugin(plugins)
            .build()
            .await;
    let client = prom_client(&instance).await;

    // The write creates `nx_phy` with Narthex storage, so every read below goes
    // through it instead of a Parquet physical table.
    prom_write(
        &client,
        "/v1/prometheus/write?physical_table=nx_phy&experimental_narthex=true",
        vec![
            prom_series("nx_metric", &[("job", "demo"), ("pod", "pod_a")], 1.5, 1000),
            prom_series("nx_metric", &[("job", "demo"), ("pod", "pod_b")], 2.5, 2000),
            prom_series("nx_builder", &[("job", "demo")], 3.5, 3000),
        ],
    )
    .await;
    let (status, ddl) = get(&client, "/v1/sql?sql=SHOW CREATE TABLE nx_phy").await;
    assert_eq!(StatusCode::OK, status, "{ddl}");
    assert!(ddl.contains("sst_format = 'narthex'"), "{ddl}");
    route.take_promql_executions();

    let labels = r#"{"status":"success","data":["__name__","job","pod"]}"#;
    let mut all_series = vec![
        label_map(&[("__name__", "nx_metric"), ("job", "demo"), ("pod", "pod_a")]),
        label_map(&[("__name__", "nx_metric"), ("job", "demo"), ("pod", "pod_b")]),
    ];
    all_series.sort();
    let labels_path = "/v1/prometheus/api/v1/labels?match[]=nx_metric&start=0&end=10000";
    let series_path = "/v1/prometheus/api/v1/series?match[]=nx_metric&start=0&end=10000";
    let nx_metric_form = [("match[]", "nx_metric"), ("start", "0"), ("end", "10000")];
    let assert_no_promql = |request: &str| {
        assert_eq!(
            0,
            route.take_promql_executions(),
            "{request}: the request must not execute PromQL"
        );
    };

    // The URL and a form body both opt into the Narthex-only route; labels
    // without `match[]` follow the same route.
    let (status, body) = get(
        &client,
        "/v1/prometheus/api/v1/labels?experimental_narthex=true",
    )
    .await;
    assert_no_promql("labels without match");
    assert_eq!(StatusCode::OK, status, "{body}");
    assert_eq!(labels, body);
    let (status, body) = get(&client, &format!("{labels_path}&experimental_narthex=true")).await;
    assert_no_promql("labels GET");
    assert_eq!(StatusCode::OK, status, "{body}");
    assert_eq!(labels, body);
    let mut form = nx_metric_form.to_vec();
    form.push(("experimental_narthex", "true"));
    let (status, body) = post_form(&client, "/v1/prometheus/api/v1/labels", &form).await;
    assert_no_promql("labels POST");
    assert_eq!(StatusCode::OK, status, "{body}");
    assert_eq!(labels, body);
    let (status, body) = get(&client, &format!("{series_path}&experimental_narthex=true")).await;
    assert_no_promql("series GET");
    assert_eq!(StatusCode::OK, status, "{body}");
    assert_eq!(all_series, series_of(&body), "{body}");
    let (status, body) = post_form(&client, "/v1/prometheus/api/v1/series", &form).await;
    assert_no_promql("series POST");
    assert_eq!(StatusCode::OK, status, "{body}");
    assert_eq!(all_series, series_of(&body), "{body}");

    // Metadata bounds are optional: the historical fixture answers without
    // bounds and with only a historical start or end.
    for bounds in ["", "&end=10000", "&start=0"] {
        for endpoint in ["labels", "series", "label/pod/values"] {
            let path = format!(
                "/v1/prometheus/api/v1/{endpoint}?match[]=nx_metric{bounds}&experimental_narthex=true"
            );
            let (status, body) = get(&client, &path).await;
            assert_no_promql(&path);
            assert_eq!(StatusCode::OK, status, "{path}: {body}");
            match endpoint {
                "labels" => assert_eq!(labels, body, "{path}: {body}"),
                "series" => assert_eq!(all_series, series_of(&body), "{path}: {body}"),
                _ => assert_eq!(
                    r#"{"status":"success","data":["pod_a","pod_b"]}"#, body,
                    "{path}: {body}"
                ),
            }
        }
    }

    // The selector's label matcher filters the series and is not reported as a label.
    let (status, body) = get(
        &client,
        r#"/v1/prometheus/api/v1/series?match[]=nx_metric{pod="pod_b"}&start=0&end=10000&experimental_narthex=true"#,
    )
    .await;
    assert_no_promql("matcher-filtered series GET");
    assert_eq!(StatusCode::OK, status, "{body}");
    assert_eq!(all_series[1..], series_of(&body), "{body}");

    // Metric discovery over both metrics the physical table holds.
    let mut discovered = all_series.clone();
    discovered.push(label_map(&[("__name__", "nx_builder"), ("job", "demo")]));
    discovered.sort();
    let (status, body) = get(
        &client,
        r#"/v1/prometheus/api/v1/series?match[]={__name__=~"nx_.*"}&start=0&end=10000&experimental_narthex=true"#,
    )
    .await;
    assert_no_promql("regex series GET");
    assert_eq!(StatusCode::OK, status, "{body}");
    assert_eq!(discovered, series_of(&body), "{body}");

    // Ordinary label values follow the switch; the legacy route still requires
    // `match[]`. Special label names keep their original path when off.
    let (status, body) = get(
        &client,
        "/v1/prometheus/api/v1/label/pod/values?match[]=nx_metric&start=0&end=10000",
    )
    .await;
    assert_eq!(StatusCode::OK, status, "{body}");
    assert_eq!(r#"{"status":"success","data":["pod_a","pod_b"]}"#, body);
    route.take_promql_executions();
    let (status, body) = get(
        &client,
        "/v1/prometheus/api/v1/label/pod/values?start=0&end=10000&experimental_narthex=true",
    )
    .await;
    assert_no_promql("pod label values without match");
    assert_eq!(StatusCode::OK, status, "{body}");
    assert_eq!(r#"{"status":"success","data":["pod_a","pod_b"]}"#, body);
    let (status, _) = get(
        &client,
        "/v1/prometheus/api/v1/label/pod/values?start=0&end=10000",
    )
    .await;
    assert_eq!(StatusCode::BAD_REQUEST, status);
    let (status, body) = get(
        &client,
        r#"/v1/prometheus/api/v1/label/__name__/values?match[]={job="demo"}&start=0&end=10000"#,
    )
    .await;
    assert_eq!(StatusCode::OK, status, "{body}");
    assert_eq!(
        r#"{"status":"success","data":["nx_builder","nx_metric"]}"#,
        body
    );
    route.take_promql_executions();
    let filtered_names_path = r#"/v1/prometheus/api/v1/label/__name__/values?match[]={job="demo"}&start=0&end=10000&experimental_narthex=true"#;
    let (status, body) = get(&client, filtered_names_path).await;
    assert_no_promql("filtered name label values");
    assert_eq!(StatusCode::OK, status, "{body}");
    assert_eq!(
        r#"{"status":"success","data":["nx_builder","nx_metric"]}"#,
        body
    );

    // Reading the same rows out of Narthex SST files rather than the memtable
    // answers identically.
    flush_table(&client, "nx_metric").await;
    let (status, body) = get(&client, &format!("{labels_path}&experimental_narthex=true")).await;
    assert_no_promql("labels GET after flush");
    assert_eq!(StatusCode::OK, status, "{body}");
    assert_eq!(labels, body);
    let (status, body) = get(&client, &format!("{series_path}&experimental_narthex=true")).await;
    assert_no_promql("series GET after flush");
    assert_eq!(StatusCode::OK, status, "{body}");
    assert_eq!(all_series, series_of(&body), "{body}");
    let (status, body) = get(&client, filtered_names_path).await;
    assert_no_promql("filtered name label values after flush");
    assert_eq!(StatusCode::OK, status, "{body}");
    assert_eq!(
        r#"{"status":"success","data":["nx_builder","nx_metric"]}"#,
        body
    );
    let (status, body) = get(
        &client,
        "/v1/prometheus/api/v1/label/pod/values?match[]=nx_metric&start=0&end=10000&experimental_narthex=true",
    )
    .await;
    assert_no_promql("pod label values after flush");
    assert_eq!(StatusCode::OK, status, "{body}");
    assert_eq!(r#"{"status":"success","data":["pod_a","pod_b"]}"#, body);

    // Axum's bool extractor and the native metadata parser reject invalid
    // values and unsupported selector shapes rather than ignoring them.
    for path in [
        "/v1/prometheus/api/v1/labels?match[]=nx_metric&experimental_narthex=invalid",
        "/v1/prometheus/api/v1/series?match[]=nx_metric&experimental_narthex=invalid",
        "/v1/prometheus/api/v1/label/pod/values?match[]=nx_metric&experimental_narthex=invalid",
        r#"/v1/prometheus/api/v1/labels?match[]={job=~".*"}&experimental_narthex=true"#,
        r#"/v1/prometheus/api/v1/series?match[]={__field__="x"}&start=0&end=10000&experimental_narthex=true"#,
        r#"/v1/prometheus/api/v1/series?match[]=nx_metric%20offset%205s&start=0&end=10000&experimental_narthex=true"#,
    ] {
        let (status, body) = get(&client, path).await;
        assert_eq!(StatusCode::BAD_REQUEST, status, "{path}: {body}");
    }
    route.take_promql_executions();

    // An absent parameter leaves the engine default (off) in place and an
    // explicit `false` restores the original legacy route.
    for path in [
        labels_path.to_string(),
        format!("{labels_path}&experimental_narthex=false"),
    ] {
        let (status, body) = get(&client, &path).await;
        let plan = route.take_plan();
        assert_eq!(StatusCode::OK, status, "{path}: {body}");
        assert_eq!(labels, body, "{path}");
        assert!(
            !executes_fused_series(&plan),
            "{path}: absent and false switches must stay on the legacy route"
        );
        route.take_promql_executions();
    }
    for path in [
        series_path.to_string(),
        format!("{series_path}&experimental_narthex=false"),
    ] {
        let (status, body) = get(&client, &path).await;
        let plan = route.take_plan();
        assert_eq!(StatusCode::OK, status, "{path}: {body}");
        assert_eq!(all_series, series_of(&body), "{path}");
        assert!(
            !executes_fused_series(&plan),
            "{path}: absent and false switches must stay on the legacy route"
        );
        route.take_promql_executions();
    }

    // Control: a Flat metric in the same schema is excluded while the switch is
    // on, including explicit, mixed and no-match requests, with no legacy
    // fallback; off restores the original catalog and legacy behavior.
    prom_write(
        &client,
        "/v1/prometheus/write?physical_table=flat_phy",
        vec![prom_series(
            "flat_metric",
            &[("job", "flat"), ("pod", "flat_pod"), ("region", "region_a")],
            4.0,
            1000,
        )],
    )
    .await;
    let (status, ddl) = get(&client, "/v1/sql?sql=SHOW CREATE TABLE flat_phy").await;
    assert_eq!(StatusCode::OK, status, "{ddl}");
    assert!(
        ddl.contains("physical_metric_table = 'true'") && !ddl.contains("narthex"),
        "{ddl}"
    );

    let flat_labels = r#"{"status":"success","data":["__name__","job","pod","region"]}"#;
    // The legacy no-match route lists every table column in the schema, including `numbers`.
    let catalog_labels =
        r#"{"status":"success","data":["__name__","job","number","pod","region"]}"#;
    let flat_label_values = r#"{"status":"success","data":["flat_pod"]}"#;
    let flat_series = vec![label_map(&[
        ("__name__", "flat_metric"),
        ("job", "flat"),
        ("pod", "flat_pod"),
        ("region", "region_a"),
    ])];
    let no_values = r#"{"status":"success","data":[]}"#;

    let (status, body) = get(
        &client,
        "/v1/prometheus/api/v1/labels?experimental_narthex=true",
    )
    .await;
    assert_no_promql("labels without match with Flat present");
    assert_eq!(StatusCode::OK, status, "{body}");
    assert_eq!(labels, body);
    for path in [
        "/v1/prometheus/api/v1/labels?match[]=flat_metric&experimental_narthex=true",
        "/v1/prometheus/api/v1/series?match[]=flat_metric&start=0&end=10000&experimental_narthex=true",
        "/v1/prometheus/api/v1/label/pod/values?match[]=flat_metric&start=0&end=10000&experimental_narthex=true",
    ] {
        let (status, body) = get(&client, path).await;
        assert_no_promql(path);
        assert_eq!(StatusCode::OK, status, "{path}: {body}");
        assert_eq!(no_values, body, "{path}");
    }
    let (status, body) = get(
        &client,
        r#"/v1/prometheus/api/v1/series?match[]={__name__=~"nx_metric|flat_metric"}&start=0&end=10000&experimental_narthex=true"#,
    )
    .await;
    assert_no_promql("mixed regex series GET");
    assert_eq!(StatusCode::OK, status, "{body}");
    assert_eq!(all_series, series_of(&body), "{body}");
    let (status, body) = get(
        &client,
        r#"/v1/prometheus/api/v1/labels?match[]=nx_metric&match[]=flat_metric&start=0&end=10000&experimental_narthex=true"#,
    )
    .await;
    assert_no_promql("mixed labels GET");
    assert_eq!(StatusCode::OK, status, "{body}");
    assert_eq!(labels, body);

    for (match_suffix, labels_suffix) in [
        ("", ""),
        ("&experimental_narthex=false", "?experimental_narthex=false"),
    ] {
        for endpoint in ["labels", "series", "label/pod/values"] {
            let path = format!(
                "/v1/prometheus/api/v1/{endpoint}?match[]=flat_metric&start=0&end=10000{match_suffix}"
            );
            let (status, body) = get(&client, &path).await;
            assert_eq!(StatusCode::OK, status, "{path}: {body}");
            match endpoint {
                "labels" => assert_eq!(flat_labels, body, "{path}"),
                "series" => assert_eq!(flat_series, series_of(&body), "{path}"),
                _ => assert_eq!(flat_label_values, body, "{path}"),
            }
            route.take_promql_executions();
        }
        let path = format!("/v1/prometheus/api/v1/labels{labels_suffix}");
        let (status, body) = get(&client, &path).await;
        assert_eq!(StatusCode::OK, status, "{path}: {body}");
        assert_eq!(catalog_labels, body, "{path}");
    }
    let (status, body) = post_form(
        &client,
        "/v1/prometheus/api/v1/series?match[]=flat_metric&start=0&end=10000&experimental_narthex=false",
        &[("experimental_narthex", "true")],
    )
    .await;
    let plan = route.take_plan();
    assert_eq!(StatusCode::OK, status, "{body}");
    assert_eq!(flat_series, series_of(&body), "{body}");
    assert!(!executes_fused_series(&plan));
    route.take_promql_executions();

    let (status, body) = post_form(
        &client,
        "/v1/prometheus/api/v1/labels?match[]=flat_metric&start=0&end=10000&experimental_narthex=true",
        &[("experimental_narthex", "false")],
    )
    .await;
    assert_no_promql("URL true overrides form false");
    assert_eq!(StatusCode::OK, status, "{body}");
    assert_eq!(no_values, body);

    let res = client
        .get("/v1/prometheus/api/v1/series?match[]=flat_metric&start=0&end=10000")
        .header("x-greptime-hints", "experimental_narthex=true")
        .send()
        .await;
    assert_eq!(StatusCode::OK, res.status());
    let body = res.text().await;
    assert_eq!(flat_series, series_of(&body), "{body}");
    assert_eq!(
        1,
        route.take_promql_executions(),
        "the hint is ignored and the request executes on the legacy route"
    );

    let mut high_cardinality = (0..129)
        .map(|i| {
            let pod = format!("pod_{i:03}");
            prom_series(
                "nx_high",
                &[("job", "high"), ("pod", pod.as_str())],
                1.0,
                1000,
            )
        })
        .collect::<Vec<_>>();
    high_cardinality.extend([
        prom_series("nx_zero", &[], 1.0, 1000),
        prom_series("nx_empty", &[("job", "demo"), ("pod", "")], 1.0, 1000),
        prom_series("nx_empty", &[("job", "demo"), ("pod", "pod_a")], 2.0, 2000),
    ]);
    prom_write(
        &client,
        "/v1/prometheus/write?physical_table=nx_phy&experimental_narthex=true",
        high_cardinality,
    )
    .await;

    for (path, expected) in [
        (
            r#"/v1/prometheus/api/v1/labels?match[]=nx_high&start=0&end=10000&experimental_narthex=true"#,
            labels,
        ),
        (
            r#"/v1/prometheus/api/v1/labels?match[]={job="high"}&start=0&end=10000&experimental_narthex=true"#,
            labels,
        ),
        (
            r#"/v1/prometheus/api/v1/labels?match[]=nx_zero&start=0&end=10000&experimental_narthex=true"#,
            r#"{"status":"success","data":["__name__"]}"#,
        ),
        (
            r#"/v1/prometheus/api/v1/labels?match[]={job="absent"}&start=0&end=10000&experimental_narthex=true"#,
            no_values,
        ),
        (
            r#"/v1/prometheus/api/v1/labels?match[]=nx_high{job="absent"}&start=0&end=10000&experimental_narthex=true"#,
            no_values,
        ),
    ] {
        let (status, body) = get(&client, path).await;
        assert_no_promql(path);
        assert_eq!(StatusCode::OK, status, "{path}: {body}");
        assert_eq!(expected, body, "{path}: {body}");
    }

    for (path, expected) in [
        (
            "/v1/prometheus/api/v1/label/pod/values?match[]=nx_empty&start=0&end=10000&experimental_narthex=true",
            r#"{"status":"success","data":["pod_a"]}"#,
        ),
        (
            "/v1/prometheus/api/v1/label/pod/values?match[]=nx_empty&start=0&end=10000&limit=1&experimental_narthex=true",
            r#"{"status":"success","data":["pod_a"]}"#,
        ),
        (
            r#"/v1/prometheus/api/v1/label/pod/values?match[]={__name__=~"nx_empty|nx_metric"}&start=0&end=10000&limit=1&experimental_narthex=true"#,
            r#"{"status":"success","data":["pod_a"]}"#,
        ),
        (
            r#"/v1/prometheus/api/v1/label/pod/values?match[]={__name__=~"nx_empty|nx_metric"}&start=0&end=10000&experimental_narthex=true"#,
            r#"{"status":"success","data":["pod_a","pod_b"]}"#,
        ),
    ] {
        let (status, body) = get(&client, path).await;
        assert_no_promql(path);
        assert_eq!(StatusCode::OK, status, "{path}: {body}");
        assert_eq!(expected, body, "{path}: {body}");
    }

    instance.guard.remove_all().await;
}

pub async fn test_prometheus_narthex_series_discovery(store_type: StorageType) {
    common_telemetry::init_default_ut_logging();
    let route = Arc::new(PromRouteObserver::default());
    let plugins = Plugins::default();
    plugins.insert::<PromQueryInterceptorRef<servers::error::Error>>(route.clone());
    let mut instance = tests_integration::standalone::GreptimeDbStandaloneBuilder::new(
        "prom_narthex_series_discovery",
    )
    .with_default_store_type(store_type)
    .with_plugin(plugins)
    .build()
    .await;
    let client = prom_client(&instance).await;

    prom_write(
        &client,
        "/v1/prometheus/write?physical_table=nx_phy&experimental_narthex=true",
        vec![
            prom_series(
                "nx_requests",
                &[("job", "demo"), ("pod", "pod_a")],
                1.0,
                1000,
            ),
            prom_series(
                "nx_requests",
                &[("job", "demo"), ("pod", "pod_b")],
                2.0,
                5000,
            ),
            prom_series(
                "nx_requests",
                &[("job", "other"), ("pod", "pod_ignored")],
                3.0,
                1000,
            ),
            prom_series(
                "nx_errors",
                &[("job", "demo"), ("zone", "zone_a")],
                4.0,
                5000,
            ),
            prom_series(
                "nx_errors",
                &[("job", "other"), ("zone", "zone_ignored")],
                5.0,
                2000,
            ),
        ],
    )
    .await;
    let (status, ddl) = get(&client, "/v1/sql?sql=SHOW CREATE TABLE nx_phy").await;
    assert_eq!(StatusCode::OK, status, "{ddl}");
    assert!(ddl.contains("sst_format = 'narthex'"), "{ddl}");

    prom_write(
        &client,
        "/v1/prometheus/write?physical_table=nx_flat_phy",
        vec![prom_series(
            "nx_flat",
            &[("job", "flat"), ("region", "region_a")],
            6.0,
            1000,
        )],
    )
    .await;
    let (status, ddl) = get(&client, "/v1/sql?sql=SHOW CREATE TABLE nx_flat_phy").await;
    assert_eq!(StatusCode::OK, status, "{ddl}");
    assert!(
        ddl.contains("physical_metric_table = 'true'") && !ddl.contains("narthex"),
        "{ddl}"
    );

    for sql in [
        "CREATE TABLE flat_fields_phy (greptime_timestamp TIMESTAMP TIME INDEX, flat_only DOUBLE) ENGINE=metric WITH ('physical_metric_table' = 'true')",
        "CREATE TABLE flat_fields (greptime_timestamp TIMESTAMP TIME INDEX, flat_only DOUBLE) ENGINE=metric WITH ('on_physical_table' = 'flat_fields_phy')",
    ] {
        let res = execute_sql(&client, sql).await;
        assert_eq!(StatusCode::OK, res.status(), "{sql}: {}", res.text().await);
    }
    let res = execute_sql(&client, "CREATE DATABASE flat_only_schema").await;
    assert_eq!(StatusCode::OK, res.status(), "{}", res.text().await);
    prom_write(
        &client,
        "/v1/prometheus/write?db=flat_only_schema&physical_table=flat_only_phy",
        vec![prom_series(
            "flat_only_metric",
            &[("job", "flat")],
            7.0,
            1000,
        )],
    )
    .await;

    let req_a = label_map(&[
        ("__name__", "nx_requests"),
        ("job", "demo"),
        ("pod", "pod_a"),
    ]);
    let req_b = label_map(&[
        ("__name__", "nx_requests"),
        ("job", "demo"),
        ("pod", "pod_b"),
    ]);
    let req_other = label_map(&[
        ("__name__", "nx_requests"),
        ("job", "other"),
        ("pod", "pod_ignored"),
    ]);
    let err_a = label_map(&[
        ("__name__", "nx_errors"),
        ("job", "demo"),
        ("zone", "zone_a"),
    ]);
    let mut all_series = vec![req_a.clone(), req_b.clone(), err_a.clone()];
    all_series.sort();
    let mut requests_series = vec![req_a.clone(), req_b.clone(), req_other.clone()];
    requests_series.sort();
    let recent = vec![req_a.clone()];
    let mut later = vec![err_a.clone(), req_b.clone()];
    later.sort();
    let no_values = r#"{"status":"success","data":[]}"#;
    let all_labels = r#"{"status":"success","data":["__name__","job","pod","zone"]}"#;
    let demo_labels = r#"{"status":"success","data":["__name__","job","pod"]}"#;
    let all_job_values = r#"{"status":"success","data":["demo","other"]}"#;
    let demo_requests = vec![req_a.clone(), req_b.clone()];
    let demo_pods = r#"{"status":"success","data":["pod_a","pod_b"]}"#;
    let recent_pods = r#"{"status":"success","data":["pod_a"]}"#;
    let recent_names = r#"{"status":"success","data":["nx_requests"]}"#;
    let window_names = r#"{"status":"success","data":["nx_errors","nx_requests"]}"#;

    fn prom_data_values(body: &str) -> Vec<String> {
        let value: Value = serde_json::from_str(body).unwrap();
        assert_eq!(Some("success"), value["status"].as_str(), "{body}");
        assert!(value.get("error").is_none(), "{body}");
        serde_json::from_value::<Vec<String>>(value["data"].clone()).unwrap()
    }

    fn assert_values_between(body: &str, required: &str, superset: &str, path: &str) {
        let actual = prom_data_values(body);
        let required = prom_data_values(required);
        let superset = prom_data_values(superset);
        assert!(
            required.iter().all(|value| actual.contains(value)),
            "{path}: missing required values: {body}"
        );
        assert!(
            actual.iter().all(|value| superset.contains(value)),
            "{path}: values outside the window superset: {body}"
        );
        let mut sorted = actual.clone();
        sorted.sort_unstable();
        sorted.dedup();
        assert_eq!(
            sorted, actual,
            "{path}: unsorted or duplicate values: {body}"
        );
    }

    fn assert_rows_between(
        actual: &[BTreeMap<String, String>],
        required: &[BTreeMap<String, String>],
        superset: &[BTreeMap<String, String>],
        path: &str,
    ) {
        assert!(
            required.iter().all(|row| actual.contains(row)),
            "{path}: missing required rows: {actual:?}"
        );
        assert!(
            actual.iter().all(|row| superset.contains(row)),
            "{path}: rows outside the window superset: {actual:?}"
        );
    }

    let check_discovery = async |client: &TestClient| {
        for (path, required, superset) in [
            (
                r#"/v1/prometheus/api/v1/series?match[]={job="demo"}&start=0&end=10&experimental_narthex=true"#,
                &all_series,
                &all_series,
            ),
            (
                r#"/v1/prometheus/api/v1/series?match[]={job="demo"}&start=0&end=3&experimental_narthex=true"#,
                &recent,
                &all_series,
            ),
            (
                r#"/v1/prometheus/api/v1/series?match[]={job="demo"}&end=3&experimental_narthex=true"#,
                &recent,
                &all_series,
            ),
            (
                r#"/v1/prometheus/api/v1/series?match[]={job="demo"}&start=3&experimental_narthex=true"#,
                &later,
                &all_series,
            ),
            (
                r#"/v1/prometheus/api/v1/series?match[]=nx_requests{job="demo"}&start=0&end=3&experimental_narthex=true"#,
                &recent,
                &demo_requests,
            ),
        ] {
            let (status, body) = get(client, path).await;
            assert_eq!(StatusCode::OK, status, "{path}: {body}");
            assert_rows_between(&series_of(&body), required, superset, path);
        }
        for (path, required, superset) in [
            (
                r#"/v1/prometheus/api/v1/labels?match[]={job="demo"}&start=0&end=10&experimental_narthex=true"#,
                all_labels,
                all_labels,
            ),
            (
                r#"/v1/prometheus/api/v1/labels?match[]={job="demo"}&start=0&end=3&experimental_narthex=true"#,
                demo_labels,
                all_labels,
            ),
            (
                r#"/v1/prometheus/api/v1/labels?match[]={job="demo"}&end=3&experimental_narthex=true"#,
                demo_labels,
                all_labels,
            ),
            (
                r#"/v1/prometheus/api/v1/label/job/values?start=0&end=10&experimental_narthex=true"#,
                all_job_values,
                all_job_values,
            ),
            (
                r#"/v1/prometheus/api/v1/label/pod/values?match[]={job="demo"}&start=0&end=3&experimental_narthex=true"#,
                recent_pods,
                demo_pods,
            ),
            (
                r#"/v1/prometheus/api/v1/label/pod/values?match[]=nx_requests{job="demo"}&start=0&end=3&experimental_narthex=true"#,
                recent_pods,
                demo_pods,
            ),
            (
                r#"/v1/prometheus/api/v1/label/__name__/values?match[]={job="demo"}&start=0&end=3&experimental_narthex=true"#,
                recent_names,
                window_names,
            ),
            (
                r#"/v1/prometheus/api/v1/label/__name__/values?match[]={job="demo"}&start=0&end=10&experimental_narthex=true"#,
                window_names,
                window_names,
            ),
            (
                r#"/v1/prometheus/api/v1/label/__name__/values?match[]={pod="pod_b"}&start=0&end=10&experimental_narthex=true"#,
                recent_names,
                recent_names,
            ),
        ] {
            let (status, body) = get(client, path).await;
            assert_eq!(StatusCode::OK, status, "{path}: {body}");
            assert_values_between(&body, required, superset, path);
        }
        for path in [
            r#"/v1/prometheus/api/v1/labels?match[]={__name__="nx_requests",__name__!="nx_requests",job="demo"}&start=0&end=10&experimental_narthex=true"#,
            r#"/v1/prometheus/api/v1/series?match[]={__name__="nx_requests",__name__!="nx_requests",job="demo"}&start=0&end=10&experimental_narthex=true"#,
        ] {
            let (status, body) = get(client, path).await;
            assert_eq!(StatusCode::OK, status, "{path}: {body}");
            assert_eq!(no_values, body, "{path}: {body}");
        }
        assert_eq!(
            0,
            route.take_promql_executions(),
            "Narthex-only metadata requests must not execute PromQL"
        );
    };

    route.take_promql_executions();
    check_discovery(&client).await;
    flush_table(&client, "nx_requests").await;
    check_discovery(&client).await;

    validate_data(
        "narthex sql distinct pod",
        &client,
        "SELECT DISTINCT pod FROM nx_requests WHERE job = 'demo' \
         AND greptime_timestamp >= '1970-01-01T00:00:00Z'::TIMESTAMP(3) \
         AND greptime_timestamp <= '1970-01-01T00:00:03Z'::TIMESTAMP(3)",
        r#"[["pod_a"]]"#,
    )
    .await;

    // ON special labels only expose authorized Narthex metrics, fields and schemas.
    for (path, expected) in [
        (
            "/v1/prometheus/api/v1/label/__name__/values?experimental_narthex=true",
            r#"{"status":"success","data":["nx_errors","nx_requests"]}"#,
        ),
        (
            r#"/v1/prometheus/api/v1/label/__name__/values?match[]={__name__=~"nx_.*"}&experimental_narthex=true"#,
            r#"{"status":"success","data":["nx_errors","nx_requests"]}"#,
        ),
        (
            "/v1/prometheus/api/v1/label/__name__/values?match[]=nx_flat&experimental_narthex=true",
            no_values,
        ),
        (
            "/v1/prometheus/api/v1/label/__field__/values?experimental_narthex=true",
            r#"{"status":"success","data":["greptime_value"]}"#,
        ),
        (
            "/v1/prometheus/api/v1/label/__field__/values?match[]=flat_fields&experimental_narthex=true",
            no_values,
        ),
        (
            "/v1/prometheus/api/v1/label/__database__/values?experimental_narthex=true&start=0&end=10",
            r#"{"status":"success","data":["public"]}"#,
        ),
        (
            "/v1/prometheus/api/v1/label/__database__/values?match[]=flat_only_metric&experimental_narthex=true&start=0&end=10",
            no_values,
        ),
    ] {
        let (status, body) = get(&client, path).await;
        assert_eq!(StatusCode::OK, status, "{path}: {body}");
        assert_eq!(expected, body, "{path}: {body}");
    }
    assert_eq!(
        0,
        route.take_promql_executions(),
        "Narthex special label metadata must not execute PromQL"
    );

    // Ordinary label matchers filter field and schema enumeration by matching
    // series within the requested bounds; a missing tag never matches a
    // non-empty value.
    for (path, expected) in [
        (
            r#"/v1/prometheus/api/v1/label/__field__/values?match[]=nx_requests{x_greptime_database=""}&start=0&end=10&experimental_narthex=true"#,
            r#"{"status":"success","data":["greptime_value"]}"#,
        ),
        (
            r#"/v1/prometheus/api/v1/label/__field__/values?match[]=nx_requests{x_greptime_database="private"}&start=0&end=10&experimental_narthex=true"#,
            no_values,
        ),
        (
            r#"/v1/prometheus/api/v1/label/__field__/values?match[]={job="demo"}&start=0&end=10&experimental_narthex=true"#,
            r#"{"status":"success","data":["greptime_value"]}"#,
        ),
        (
            r#"/v1/prometheus/api/v1/label/__field__/values?match[]={__name__=~"nx_(errors|requests)",job="demo"}&start=0&end=10&experimental_narthex=true"#,
            r#"{"status":"success","data":["greptime_value"]}"#,
        ),
        (
            r#"/v1/prometheus/api/v1/label/__field__/values?match[]={__schema__="public"}&start=0&end=10&experimental_narthex=true"#,
            r#"{"status":"success","data":["greptime_value"]}"#,
        ),
        (
            r#"/v1/prometheus/api/v1/label/__field__/values?match[]={__schema__="flat_only_schema"}&start=0&end=10&experimental_narthex=true"#,
            no_values,
        ),
        (
            r#"/v1/prometheus/api/v1/label/__field__/values?match[]=nx_requests{job="absent"}&start=0&end=10&experimental_narthex=true"#,
            no_values,
        ),
    ] {
        let (status, body) = get(&client, path).await;
        assert_eq!(StatusCode::OK, status, "{path}: {body}");
        assert_eq!(expected, body, "{path}: {body}");
    }
    for alias in ["__database__", "__schema__", "x_greptime_database"] {
        for (selector, bounds, expected) in [
            (
                r#"nx_requests{x_greptime_database=""}"#,
                "start=0&end=10",
                r#"{"status":"success","data":["public"]}"#,
            ),
            (
                r#"nx_requests{x_greptime_database="private"}"#,
                "start=0&end=10",
                no_values,
            ),
            (
                r#"{job="demo"}"#,
                "start=0&end=10",
                r#"{"status":"success","data":["public"]}"#,
            ),
            (
                r#"nx_requests{__schema__="public",job="demo"}"#,
                "start=0&end=10",
                r#"{"status":"success","data":["public"]}"#,
            ),
            (
                r#"nx_requests{__schema__="public",job="absent"}"#,
                "start=0&end=10",
                no_values,
            ),
        ] {
            let path = format!(
                "/v1/prometheus/api/v1/label/{alias}/values?match[]={selector}&{bounds}&experimental_narthex=true"
            );
            let (status, body) = get(&client, &path).await;
            assert_eq!(StatusCode::OK, status, "{path}: {body}");
            assert_eq!(expected, body, "{path}: {body}");
        }
    }
    assert_eq!(
        0,
        route.take_promql_executions(),
        "Narthex special label metadata must not execute PromQL"
    );

    // OFF keeps the original catalog-backed special labels and legacy ordinary
    // label values, including Flat-only fields and schemas.
    for (path, expected) in [
        (
            "/v1/prometheus/api/v1/label/__name__/values",
            r#"{"status":"success","data":["flat_fields","nx_errors","nx_flat","nx_requests"]}"#,
        ),
        (
            "/v1/prometheus/api/v1/label/__name__/values?match[]=nx_flat&experimental_narthex=false",
            r#"{"status":"success","data":["nx_flat"]}"#,
        ),
        (
            "/v1/prometheus/api/v1/label/__field__/values",
            r#"{"status":"success","data":["flat_only","greptime_value"]}"#,
        ),
        (
            "/v1/prometheus/api/v1/label/__field__/values?match[]=flat_fields&experimental_narthex=false",
            r#"{"status":"success","data":["flat_only"]}"#,
        ),
        (
            "/v1/prometheus/api/v1/label/__database__/values?match[]=flat_only_metric&start=0&end=10",
            r#"{"status":"success","data":["flat_only_schema"]}"#,
        ),
        (
            "/v1/prometheus/api/v1/label/__database__/values?match[]=flat_only_metric&start=0&end=10&experimental_narthex=false",
            r#"{"status":"success","data":["flat_only_schema"]}"#,
        ),
        (
            "/v1/prometheus/api/v1/label/job/values?match[]=nx_flat&start=0&end=10",
            r#"{"status":"success","data":["flat"]}"#,
        ),
        (
            "/v1/prometheus/api/v1/label/job/values?match[]=nx_flat&start=0&end=10&experimental_narthex=false",
            r#"{"status":"success","data":["flat"]}"#,
        ),
    ] {
        let (status, body) = get(&client, path).await;
        assert_eq!(StatusCode::OK, status, "{path}: {body}");
        assert_eq!(expected, body, "{path}: {body}");
    }
    let (status, body) = get(
        &client,
        "/v1/prometheus/api/v1/label/job/values?start=0&end=10",
    )
    .await;
    assert_eq!(StatusCode::BAD_REQUEST, status, "{body}");
    route.take_promql_executions();

    // Rejected physical-table rename leaves metadata ownership on the Narthex
    // physical table intact.
    let check_ownership = async |client: &TestClient| {
        for (path, expected_series) in [
            (
                r#"/v1/prometheus/api/v1/series?match[]={job="demo"}&start=1&end=10&experimental_narthex=true"#,
                &all_series,
            ),
            (
                r#"/v1/prometheus/api/v1/series?match[]=nx_requests&start=1&end=10&experimental_narthex=true"#,
                &requests_series,
            ),
        ] {
            let (status, body) = get(client, path).await;
            assert_eq!(StatusCode::OK, status, "{path}: {body}");
            assert_eq!(expected_series, &series_of(&body), "{path}: {body}");
        }
        let (status, body) = get(
            client,
            r#"/v1/prometheus/api/v1/label/job/values?match[]=nx_requests&start=1&end=10&experimental_narthex=true"#,
        )
        .await;
        assert_eq!(StatusCode::OK, status, "{body}");
        assert_eq!(r#"{"status":"success","data":["demo","other"]}"#, body);
        assert_eq!(
            0,
            route.take_promql_executions(),
            "metadata discovery must not execute PromQL"
        );
    };

    route.take_promql_executions();
    check_ownership(&client).await;
    let response = execute_sql(&client, "ALTER TABLE nx_phy RENAME nx_phy_renamed").await;
    let status = response.status();
    let body = response.text().await;
    assert!(!status.is_success(), "{status}: {body}");
    assert!(
        body.contains("Unsupported operation: rename metric physical table"),
        "{status}: {body}"
    );
    let (status, ddl) = get(&client, "/v1/sql?sql=SHOW CREATE TABLE nx_phy").await;
    assert_eq!(StatusCode::OK, status, "{ddl}");
    assert!(ddl.contains("sst_format = 'narthex'"), "{ddl}");
    route.take_promql_executions();
    check_ownership(&client).await;

    // Bulk discovery across many Narthex metrics on one physical table.
    let bulk_names = (0..129)
        .map(|i| format!("nx_bulk_{i:03}"))
        .collect::<Vec<_>>();
    let bulk_series = bulk_names
        .iter()
        .map(|name| prom_series(name, &[("job", "demo"), ("pod", "pod_a")], 1.0, 1000))
        .collect::<Vec<_>>();
    prom_write(
        &client,
        "/v1/prometheus/write?physical_table=nx_phy&experimental_narthex=true",
        bulk_series,
    )
    .await;
    let mut expected_bulk = bulk_names
        .iter()
        .map(|name| {
            label_map(&[
                ("__name__", name.as_str()),
                ("job", "demo"),
                ("pod", "pod_a"),
            ])
        })
        .collect::<Vec<_>>();
    expected_bulk.sort();

    // `req_a` has the same labels and stays outside the name regex.
    let bulk_path = r#"/v1/prometheus/api/v1/series?match[]={__name__=~"nx_bulk_.*",job="demo"}&start=0&end=10000&experimental_narthex=true"#;
    let (status, body) = get(&client, bulk_path).await;
    assert_eq!(StatusCode::OK, status, "{body}");
    assert_eq!(expected_bulk, series_of(&body), "{body}");
    flush_table(&client, "nx_bulk_000").await;
    let (status, body) = get(&client, bulk_path).await;
    assert_eq!(StatusCode::OK, status, "{body}");
    assert_eq!(expected_bulk, series_of(&body), "{body}");
    assert_eq!(
        0,
        route.take_promql_executions(),
        "bulk Narthex series discovery must not execute PromQL"
    );

    instance.guard.remove_all().await;
}

fn narthex_parts(root: &std::path::Path, extension: &str) -> Vec<std::path::PathBuf> {
    fn visit(dir: &std::path::Path, extension: &str, out: &mut Vec<std::path::PathBuf>) {
        let Ok(entries) = std::fs::read_dir(dir) else {
            return;
        };
        for entry in entries.flatten() {
            let path = entry.path();
            if path.is_dir() {
                visit(&path, extension, out);
            } else if path.extension().and_then(|ext| ext.to_str()) == Some(extension) {
                out.push(path);
            }
        }
    }

    let mut parts = Vec::new();
    visit(root, extension, &mut parts);
    parts.sort();
    parts
}

fn hide_narthex_parts(
    parts: &[std::path::PathBuf],
) -> Vec<(std::path::PathBuf, std::path::PathBuf)> {
    parts
        .iter()
        .map(|path| {
            let extension = path.extension().and_then(|ext| ext.to_str()).unwrap();
            let hidden = path.with_extension(format!("{extension}.hidden"));
            std::fs::rename(path, &hidden).unwrap();
            (path.clone(), hidden)
        })
        .collect()
}

fn restore_narthex_parts(hidden: &[(std::path::PathBuf, std::path::PathBuf)]) {
    for (path, hidden) in hidden {
        std::fs::rename(hidden, path).unwrap();
    }
}

async fn assert_prom_metadata_error(client: &TestClient, path: &str) {
    let (status, body) = get(client, path).await;
    let value: Value = serde_json::from_str(&body).unwrap_or(Value::Null);
    assert!(
        status != StatusCode::OK || value["status"] == "error",
        "{path}: expected an error, got {status}: {body}"
    );
    assert!(
        value.get("data").is_none() || value["data"].is_null(),
        "{path}: error must not carry partial data: {body}"
    );
}

/// Verifies native Narthex metadata answers from catalog and `.series` files
/// even when `.samples` are unavailable.
pub async fn test_prometheus_narthex_metadata_without_samples(store_type: StorageType) {
    if store_type != StorageType::File {
        return;
    }
    common_telemetry::init_default_ut_logging();
    let mut instance = tests_integration::standalone::GreptimeDbStandaloneBuilder::new(
        "prom_narthex_metadata_without_samples",
    )
    .with_default_store_type(StorageType::File)
    .with_mito_config(mito2::config::MitoConfig {
        experimental_series_index_maintenance_interval: Duration::from_secs(3600),
        min_compaction_interval: Duration::from_secs(3600),
        schedule_compaction_after_edit: false,
        ..Default::default()
    })
    .build()
    .await;
    let client = prom_client(&instance).await;
    // The test hides one series index, so every metric must share a region.
    let response = execute_sql(
        &client,
        "CREATE TABLE nx_phy (greptime_timestamp TIMESTAMP TIME INDEX, greptime_value DOUBLE) \
         ENGINE=metric WITH (physical_metric_table='true', sst_format='narthex', metric_table_partitions='1')",
    )
    .await;
    assert!(response.status().is_success(), "{}", response.text().await);

    prom_write(
        &client,
        "/v1/prometheus/write?physical_table=nx_phy&experimental_narthex=true",
        vec![
            prom_series(
                "nx_requests",
                &[("job", "demo"), ("pod", "pod_a")],
                1.0,
                1000,
            ),
            prom_series(
                "nx_requests",
                &[("job", "demo"), ("pod", "pod_b")],
                2.0,
                2500,
            ),
            prom_series(
                "nx_errors",
                &[("job", "demo"), ("zone", "zone_a")],
                3.0,
                2000,
            ),
            prom_series("nx_zero", &[], 4.0, 2500),
        ],
    )
    .await;
    let (status, ddl) = get(&client, "/v1/sql?sql=SHOW CREATE TABLE nx_phy").await;
    assert_eq!(StatusCode::OK, status, "{ddl}");
    assert!(ddl.contains("sst_format = 'narthex'"), "{ddl}");
    flush_table(&client, "nx_requests").await;

    prom_write(
        &client,
        "/v1/prometheus/write?physical_table=nx_phy&experimental_narthex=true",
        vec![
            prom_series(
                "nx_requests",
                &[("job", "demo"), ("pod", "pod_c")],
                5.0,
                5000,
            ),
            prom_series(
                "nx_errors",
                &[("job", "other"), ("zone", "zone_b")],
                6.0,
                6000,
            ),
        ],
    )
    .await;
    flush_table(&client, "nx_requests").await;

    let data_root = std::path::Path::new(&instance.opts.storage.data_home).join("data");
    let samples = narthex_parts(&data_root, "samples");
    let series_indexes = narthex_parts(&data_root, "series");
    assert!(
        !samples.is_empty(),
        "expected flushed samples under {data_root:?}"
    );
    assert!(
        series_indexes.len() >= 2,
        "expected a series index per flush under {data_root:?}: {series_indexes:?}"
    );

    // An essential unreadable index fails metadata requests instead of
    // falling back to samples or returning the readable half.
    let hidden_series = hide_narthex_parts(&series_indexes[..1]);
    for path in [
        r#"/v1/prometheus/api/v1/labels?match[]={job="demo"}&start=0&end=10&experimental_narthex=true"#,
        r#"/v1/prometheus/api/v1/series?match[]={job="demo"}&start=0&end=10&experimental_narthex=true"#,
        r#"/v1/prometheus/api/v1/label/job/values?start=0&end=10&experimental_narthex=true"#,
        r#"/v1/prometheus/api/v1/label/pod/values?match[]={job="demo"}&start=0&end=10&experimental_narthex=true"#,
        r#"/v1/prometheus/api/v1/label/__name__/values?match[]={job="demo"}&start=0&end=10&experimental_narthex=true"#,
    ] {
        assert_prom_metadata_error(&client, path).await;
    }
    restore_narthex_parts(&hidden_series);

    let req_a = label_map(&[
        ("__name__", "nx_requests"),
        ("job", "demo"),
        ("pod", "pod_a"),
    ]);
    let req_b = label_map(&[
        ("__name__", "nx_requests"),
        ("job", "demo"),
        ("pod", "pod_b"),
    ]);
    let req_c = label_map(&[
        ("__name__", "nx_requests"),
        ("job", "demo"),
        ("pod", "pod_c"),
    ]);
    let err_a = label_map(&[
        ("__name__", "nx_errors"),
        ("job", "demo"),
        ("zone", "zone_a"),
    ]);
    let err_other = label_map(&[
        ("__name__", "nx_errors"),
        ("job", "other"),
        ("zone", "zone_b"),
    ]);
    let zero = label_map(&[("__name__", "nx_zero")]);
    let mut all_demo = vec![req_a.clone(), req_b.clone(), req_c.clone(), err_a.clone()];
    all_demo.sort();

    let hidden_samples = hide_narthex_parts(&samples);

    let (status, body) = get(
        &client,
        r#"/v1/prometheus/api/v1/series?match[]={job="demo"}&start=0&end=10&experimental_narthex=true"#,
    )
    .await;
    assert_eq!(StatusCode::OK, status, "{body}");
    assert_eq!(all_demo, series_of(&body), "{body}");

    let (status, body) = get(
        &client,
        r#"/v1/prometheus/api/v1/series?match[]={job="other"}&start=0&end=10&experimental_narthex=true"#,
    )
    .await;
    assert_eq!(StatusCode::OK, status, "{body}");
    assert_eq!(vec![err_other], series_of(&body), "{body}");

    let (status, body) = get(
        &client,
        r#"/v1/prometheus/api/v1/series?match[]={job="demo"}&start=0&end=2&experimental_narthex=true"#,
    )
    .await;
    assert_eq!(StatusCode::OK, status, "{body}");
    let narrowed = series_of(&body);
    assert!(narrowed.contains(&req_a), "{body}");
    assert!(narrowed.contains(&err_a), "{body}");
    assert!(
        narrowed
            .iter()
            .all(|labels| labels.get("job").map(String::as_str) == Some("demo")),
        "{body}"
    );

    let (status, body) = get(
        &client,
        r#"/v1/prometheus/api/v1/series?match[]=nx_zero&start=0&end=10&experimental_narthex=true"#,
    )
    .await;
    assert_eq!(StatusCode::OK, status, "{body}");
    assert_eq!(vec![zero], series_of(&body), "{body}");

    for (path, expected) in [
        (
            "/v1/prometheus/api/v1/labels?experimental_narthex=true",
            r#"{"status":"success","data":["__name__","job","pod","zone"]}"#,
        ),
        (
            r#"/v1/prometheus/api/v1/labels?match[]={job="demo"}&start=0&end=10&experimental_narthex=true"#,
            r#"{"status":"success","data":["__name__","job","pod","zone"]}"#,
        ),
        (
            r#"/v1/prometheus/api/v1/labels?match[]=nx_zero&start=0&end=10&experimental_narthex=true"#,
            r#"{"status":"success","data":["__name__"]}"#,
        ),
        (
            r#"/v1/prometheus/api/v1/label/job/values?start=0&end=10&experimental_narthex=true"#,
            r#"{"status":"success","data":["demo","other"]}"#,
        ),
        (
            r#"/v1/prometheus/api/v1/label/pod/values?match[]={job="demo"}&start=0&end=10&experimental_narthex=true"#,
            r#"{"status":"success","data":["pod_a","pod_b","pod_c"]}"#,
        ),
        (
            r#"/v1/prometheus/api/v1/label/__name__/values?match[]={job="demo"}&start=0&end=10&experimental_narthex=true"#,
            r#"{"status":"success","data":["nx_errors","nx_requests"]}"#,
        ),
        (
            r#"/v1/prometheus/api/v1/label/__name__/values?match[]={job="other"}&start=0&end=10&experimental_narthex=true"#,
            r#"{"status":"success","data":["nx_errors"]}"#,
        ),
        (
            "/v1/prometheus/api/v1/label/__name__/values?experimental_narthex=true",
            r#"{"status":"success","data":["nx_errors","nx_requests","nx_zero"]}"#,
        ),
    ] {
        let (status, body) = get(&client, path).await;
        assert_eq!(StatusCode::OK, status, "{path}: {body}");
        assert_eq!(expected, body, "{path}: {body}");
    }

    // Metadata combining live `.series` rows with newly written memtable-only
    // distinct series must keep exact tag and table-ID filters.
    prom_write(
        &client,
        "/v1/prometheus/write?physical_table=nx_phy&experimental_narthex=true",
        vec![
            prom_series("nx_mem", &[("job", "demo"), ("pod", "pod_a")], 7.0, 8000),
            prom_series(
                "nx_requests",
                &[("job", "demo"), ("pod", "pod_mem")],
                8.0,
                8000,
            ),
            prom_series(
                "nx_errors",
                &[("job", "mem"), ("zone", "zone_mem")],
                9.0,
                8000,
            ),
        ],
    )
    .await;

    let mem_a = label_map(&[("__name__", "nx_mem"), ("job", "demo"), ("pod", "pod_a")]);
    let req_mem = label_map(&[
        ("__name__", "nx_requests"),
        ("job", "demo"),
        ("pod", "pod_mem"),
    ]);
    let err_mem = label_map(&[
        ("__name__", "nx_errors"),
        ("job", "mem"),
        ("zone", "zone_mem"),
    ]);
    let mut mixed_demo = all_demo.clone();
    mixed_demo.extend([mem_a.clone(), req_mem.clone()]);
    mixed_demo.sort();

    let (status, body) = get(
        &client,
        r#"/v1/prometheus/api/v1/series?match[]={job="demo"}&start=0&end=10&experimental_narthex=true"#,
    )
    .await;
    assert_eq!(StatusCode::OK, status, "{body}");
    assert_eq!(mixed_demo, series_of(&body), "{body}");

    let (status, body) = get(
        &client,
        r#"/v1/prometheus/api/v1/series?match[]={job="demo"}&start=0&end=2&experimental_narthex=true"#,
    )
    .await;
    assert_eq!(StatusCode::OK, status, "{body}");
    let mixed_narrowed = series_of(&body);
    assert!(mixed_narrowed.contains(&req_a), "{body}");
    assert!(mixed_narrowed.contains(&err_a), "{body}");
    assert!(
        mixed_narrowed
            .iter()
            .all(|labels| labels.get("job").map(String::as_str) == Some("demo")),
        "{body}"
    );

    for (path, expected_series) in [
        (
            r#"/v1/prometheus/api/v1/series?match[]={pod="pod_mem"}&start=0&end=10&experimental_narthex=true"#,
            vec![req_mem.clone()],
        ),
        (
            r#"/v1/prometheus/api/v1/series?match[]={job="mem"}&start=0&end=10&experimental_narthex=true"#,
            vec![err_mem.clone()],
        ),
        (
            r#"/v1/prometheus/api/v1/series?match[]=nx_requests{job="demo",pod="pod_a"}&start=0&end=10&experimental_narthex=true"#,
            vec![req_a.clone()],
        ),
        (
            r#"/v1/prometheus/api/v1/series?match[]=nx_mem{job="demo",pod="pod_a"}&start=0&end=10&experimental_narthex=true"#,
            vec![mem_a.clone()],
        ),
    ] {
        let (status, body) = get(&client, path).await;
        assert_eq!(StatusCode::OK, status, "{path}: {body}");
        assert_eq!(expected_series, series_of(&body), "{path}: {body}");
    }

    for (path, expected) in [
        (
            r#"/v1/prometheus/api/v1/labels?match[]={job="demo"}&start=0&end=10&experimental_narthex=true"#,
            r#"{"status":"success","data":["__name__","job","pod","zone"]}"#,
        ),
        (
            r#"/v1/prometheus/api/v1/label/job/values?start=0&end=10&experimental_narthex=true"#,
            r#"{"status":"success","data":["demo","mem","other"]}"#,
        ),
        (
            r#"/v1/prometheus/api/v1/label/pod/values?match[]={job="demo"}&start=0&end=10&experimental_narthex=true"#,
            r#"{"status":"success","data":["pod_a","pod_b","pod_c","pod_mem"]}"#,
        ),
        (
            r#"/v1/prometheus/api/v1/label/zone/values?match[]={job="mem"}&start=0&end=10&experimental_narthex=true"#,
            r#"{"status":"success","data":["zone_mem"]}"#,
        ),
        (
            r#"/v1/prometheus/api/v1/label/__name__/values?match[]={pod="pod_mem"}&start=0&end=10&experimental_narthex=true"#,
            r#"{"status":"success","data":["nx_requests"]}"#,
        ),
        (
            r#"/v1/prometheus/api/v1/label/__name__/values?match[]={job="mem"}&start=0&end=10&experimental_narthex=true"#,
            r#"{"status":"success","data":["nx_errors"]}"#,
        ),
        (
            r#"/v1/prometheus/api/v1/series?match[]={job="mem",pod="pod_mem"}&start=0&end=10&experimental_narthex=true"#,
            r#"{"status":"success","data":[]}"#,
        ),
        (
            r#"/v1/prometheus/api/v1/series?match[]=nx_mem{job="mem"}&start=0&end=10&experimental_narthex=true"#,
            r#"{"status":"success","data":[]}"#,
        ),
        (
            r#"/v1/prometheus/api/v1/series?match[]=nx_requests{job="mem"}&start=0&end=10&experimental_narthex=true"#,
            r#"{"status":"success","data":[]}"#,
        ),
    ] {
        let (status, body) = get(&client, path).await;
        assert_eq!(StatusCode::OK, status, "{path}: {body}");
        assert_eq!(expected, body, "{path}: {body}");
    }

    let res = execute_sql(&client, "SELECT greptime_value FROM nx_requests").await;
    let status = res.status();
    let body = res.text().await;
    assert!(
        status != StatusCode::OK || body.contains("\"error\""),
        "SQL reads must still require samples: {status}: {body}"
    );
    let res = client
        .get("/v1/prometheus/api/v1/query?query=nx_requests&time=2&experimental_narthex=true")
        .send()
        .await;
    let status = res.status();
    let body = res.text().await;
    let value: Value = serde_json::from_str(&body).unwrap_or(Value::Null);
    assert!(
        status != StatusCode::OK || value["status"] == "error",
        "PromQL reads must still require samples: {status}: {body}"
    );

    restore_narthex_parts(&hidden_samples);
    instance.guard.remove_all().await;
}

async fn setup_narthex_partitioned_metadata(instance: &Instance, client: &TestClient) {
    tests_integration::test_util::create_legacy_narthex_table(
        instance,
        "CREATE TABLE nx_part_phy (greptime_timestamp TIMESTAMP(3) TIME INDEX, host STRING, \
         job STRING, pod STRING, greptime_value DOUBLE, PRIMARY KEY(host, job, pod)) \
         PARTITION ON COLUMNS (host) (host < 'm', host >= 'm') ENGINE=metric \
         WITH ('physical_metric_table'='true', 'sst_format'='narthex')",
        session::context::QueryContext::arc(),
    )
    .await;
    let (status, ddl) = get(client, "/v1/sql?sql=SHOW CREATE TABLE nx_part_phy").await;
    assert_eq!(StatusCode::OK, status, "{ddl}");
    assert!(
        ddl.contains("sst_format = 'narthex'") && ddl.contains("PARTITION ON COLUMNS"),
        "{ddl}"
    );

    prom_write(
        client,
        "/v1/prometheus/write?physical_table=nx_part_phy&experimental_narthex=true",
        vec![
            prom_series(
                "nx_part_requests",
                &[("host", "a"), ("job", "demo"), ("pod", "pod_a")],
                1.0,
                1000,
            ),
            prom_series(
                "nx_part_requests",
                &[("host", "z"), ("job", "demo"), ("pod", "pod_b")],
                2.0,
                2000,
            ),
            prom_series(
                "nx_part_errors",
                &[("host", "a"), ("job", "other"), ("pod", "pod_c")],
                3.0,
                1000,
            ),
        ],
    )
    .await;
}

async fn check_narthex_partitioned_metadata(client: &TestClient) {
    let req_a = label_map(&[
        ("__name__", "nx_part_requests"),
        ("host", "a"),
        ("job", "demo"),
        ("pod", "pod_a"),
    ]);
    let req_b = label_map(&[
        ("__name__", "nx_part_requests"),
        ("host", "z"),
        ("job", "demo"),
        ("pod", "pod_b"),
    ]);
    let err_a = label_map(&[
        ("__name__", "nx_part_errors"),
        ("host", "a"),
        ("job", "other"),
        ("pod", "pod_c"),
    ]);
    let mut demo = vec![req_a, req_b.clone()];
    demo.sort();

    let (status, body) = get(
        client,
        r#"/v1/prometheus/api/v1/series?match[]={job="demo"}&start=0&end=10000&experimental_narthex=true"#,
    )
    .await;
    assert_eq!(StatusCode::OK, status, "{body}");
    assert_eq!(demo, series_of(&body), "{body}");

    let (status, body) = get(
        client,
        r#"/v1/prometheus/api/v1/series?match[]=nx_part_requests{pod="pod_b"}&start=0&end=10000&experimental_narthex=true"#,
    )
    .await;
    assert_eq!(StatusCode::OK, status, "{body}");
    assert_eq!(vec![req_b], series_of(&body), "{body}");

    let (status, body) = get(
        client,
        r#"/v1/prometheus/api/v1/series?match[]={job="other"}&start=0&end=10000&experimental_narthex=true"#,
    )
    .await;
    assert_eq!(StatusCode::OK, status, "{body}");
    assert_eq!(vec![err_a], series_of(&body), "{body}");

    let (status, body) = get(
        client,
        r#"/v1/prometheus/api/v1/labels?match[]={job="demo"}&start=0&end=10000&experimental_narthex=true"#,
    )
    .await;
    assert_eq!(StatusCode::OK, status, "{body}");
    assert_eq!(
        r#"{"status":"success","data":["__name__","host","job","pod"]}"#, body,
        "{body}"
    );

    let (status, body) = get(
        client,
        r#"/v1/prometheus/api/v1/label/pod/values?match[]=nx_part_requests&start=0&end=10000&experimental_narthex=true"#,
    )
    .await;
    assert_eq!(StatusCode::OK, status, "{body}");
    assert_eq!(
        r#"{"status":"success","data":["pod_a","pod_b"]}"#, body,
        "{body}"
    );
}

pub async fn test_prometheus_narthex_partitioned_metadata(store_type: StorageType) {
    common_telemetry::init_default_ut_logging();
    let mut instance = tests_integration::standalone::GreptimeDbStandaloneBuilder::new(
        "prom_narthex_partitioned_metadata",
    )
    .with_default_store_type(store_type)
    .build()
    .await;
    let client = prom_client(&instance).await;

    setup_narthex_partitioned_metadata(instance.fe_instance(), &client).await;
    check_narthex_partitioned_metadata(&client).await;
    flush_table(&client, "nx_part_phy").await;
    check_narthex_partitioned_metadata(&client).await;
    instance.guard.remove_all().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn test_prometheus_narthex_partitioned_metadata_cluster() {
    common_telemetry::init_default_ut_logging();
    let mut instance = MockInstanceImpl::Distributed(
        tests_integration::cluster::GreptimeDbClusterBuilder::new(
            "prom_narthex_partitioned_metadata_cluster",
        )
        .await
        .with_datanodes(2)
        .with_real_datanode_grpc_addr(true)
        .with_frontend_real_datanode_grpc(true)
        .build(false)
        .await,
    );
    let server = build_test_prom_server(instance.frontend(), false, None).build();
    let client = TestClient::new(server.build(server.make_app()).unwrap()).await;

    setup_narthex_partitioned_metadata(&instance.frontend(), &client).await;
    check_narthex_partitioned_metadata(&client).await;
    flush_table(&client, "nx_part_phy").await;

    {
        let MockInstanceImpl::Distributed(cluster) = &instance else {
            unreachable!();
        };
        let data_roots = cluster
            .datanode_options
            .iter()
            .map(|opts| std::path::Path::new(&opts.storage.data_home).join("data"))
            .collect::<Vec<_>>();
        assert_eq!(2, data_roots.len(), "{data_roots:?}");
        assert_ne!(data_roots[0], data_roots[1], "{data_roots:?}");
        let samples = data_roots
            .iter()
            .map(|root| {
                let series = narthex_parts(root, "series");
                let samples = narthex_parts(root, "samples");
                assert!(
                    !series.is_empty(),
                    "{root:?} has no .series files: {series:?}"
                );
                assert!(
                    !samples.is_empty(),
                    "{root:?} has no .samples files: {samples:?}"
                );
                samples
            })
            .collect::<Vec<_>>();

        let datanode_ids = cluster
            .datanode_options
            .iter()
            .map(|opts| opts.node_id.unwrap())
            .collect::<Vec<_>>();
        let requests = |datanode_id| {
            cluster
                .datanode_rpc_stats(datanode_id)
                .expect("real datanode grpc stats")
                .requests()
        };
        let before = datanode_ids
            .iter()
            .map(|datanode_id| requests(*datanode_id))
            .collect::<Vec<_>>();

        let hidden_samples = samples
            .into_iter()
            .map(|samples| hide_narthex_parts(&samples))
            .collect::<Vec<_>>();
        check_narthex_partitioned_metadata(&client).await;
        for hidden in &hidden_samples {
            restore_narthex_parts(hidden);
        }

        for (datanode_id, before) in datanode_ids.iter().zip(before) {
            let after = requests(*datanode_id);
            assert!(
                after > before,
                "datanode {datanode_id} served no metadata DoGet with samples hidden: before {before}, after {after}"
            );
        }
    }

    instance.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn test_prometheus_name_regex_permission_filtering() {
    common_telemetry::init_default_ut_logging();

    struct DenyNarthexMetric;
    impl auth::PermissionChecker for DenyNarthexMetric {
        fn check_permission(
            &self,
            _: auth::UserInfoRef,
            req: auth::PermissionReq,
        ) -> auth::error::Result<auth::PermissionResp> {
            let denied = matches!(
                req,
                auth::PermissionReq::SchemaRead { schema, .. } if schema == "denied_schema"
            );
            Ok(if denied {
                auth::PermissionResp::Reject
            } else {
                auth::PermissionResp::Allow
            })
        }

        fn uses_table_targets(&self) -> bool {
            true
        }

        fn check_permission_with_table_targets(
            &self,
            _: auth::UserInfoRef,
            req: auth::PermissionReq,
            targets: auth::PermissionTableTargets,
            _: Option<&str>,
        ) -> auth::error::Result<auth::PermissionResp> {
            let denied = matches!(
                req,
                auth::PermissionReq::Action(action) if action == auth::PROMQL_QUERY
            ) && match targets {
                auth::PermissionTableTargets::Unresolved => true,
                auth::PermissionTableTargets::Resolved(ref targets) => {
                    targets.iter().any(|target| {
                        target.table == "nx_requests" || target.table == "nx_denied_hist"
                    })
                }
            };
            Ok(if denied {
                auth::PermissionResp::Reject
            } else {
                auth::PermissionResp::Allow
            })
        }
    }

    let plugins = Plugins::default();
    plugins.insert::<auth::PermissionCheckerRef>(Arc::new(DenyNarthexMetric));
    let mut instance = tests_integration::standalone::GreptimeDbStandaloneBuilder::new(
        "prom_name_regex_permission",
    )
    .with_default_store_type(StorageType::File)
    .with_plugin(plugins)
    .build()
    .await;
    let client = prom_client(&instance).await;

    prom_write(
        &client,
        "/v1/prometheus/write?physical_table=nx_phy&experimental_narthex=true",
        vec![prom_series(
            "nx_requests",
            &[("job", "demo"), ("pod", "pod_a")],
            1.0,
            1000,
        )],
    )
    .await;
    prom_write(
        &client,
        "/v1/prometheus/write?physical_table=nx_flat_phy",
        vec![prom_series(
            "nx_flat",
            &[("job", "flat"), ("region", "region_a")],
            2.0,
            1000,
        )],
    )
    .await;
    for (table, narthex) in [("nx_phy", true), ("nx_flat_phy", false)] {
        let (status, ddl) = get(&client, &format!("/v1/sql?sql=SHOW CREATE TABLE {table}")).await;
        assert_eq!(StatusCode::OK, status, "{ddl}");
        assert_eq!(narthex, ddl.contains("sst_format = 'narthex'"), "{ddl}");
    }

    validate_data(
        "name regex permission rows",
        &client,
        "SELECT COUNT(*) FROM nx_requests",
        "[[1]]",
    )
    .await;

    let endpoints = [
        ("labels", "/v1/prometheus/api/v1/labels"),
        ("series", "/v1/prometheus/api/v1/series"),
        ("label values", "/v1/prometheus/api/v1/label/job/values"),
    ];
    let combined_regex = r#"{__name__=~"^(nx_requests|nx_flat)$"}"#;
    let denied_regex = r#"{__name__=~"^nx_requests$"}"#;
    let no_values = json!({"status": "success", "data": []});

    for (endpoint, path) in endpoints {
        let (status, body) = get(
            &client,
            &format!("{path}?match[]={combined_regex}&start=1&end=10&experimental_narthex=true"),
        )
        .await;
        assert_eq!(StatusCode::OK, status, "{endpoint}: {body}");
        assert_eq!(
            no_values,
            serde_json::from_str::<Value>(&body).unwrap(),
            "{endpoint}: {body}"
        );
        let (status, body) = get(
            &client,
            &format!("{path}?match[]=nx_flat&start=1&end=10&experimental_narthex=true"),
        )
        .await;
        assert_eq!(StatusCode::OK, status, "{endpoint}: {body}");
        assert_eq!(
            no_values,
            serde_json::from_str::<Value>(&body).unwrap(),
            "{endpoint}: {body}"
        );
        let (status, body) = get(
            &client,
            &format!("{path}?match[]={denied_regex}&start=1&end=10&experimental_narthex=true"),
        )
        .await;
        assert_eq!(StatusCode::OK, status, "{endpoint}: {body}");
        assert_eq!(
            no_values,
            serde_json::from_str::<Value>(&body).unwrap(),
            "{endpoint}: {body}"
        );
        let (status, body) = get(
            &client,
            &format!("{path}?match[]=nx_requests&start=1&end=10&experimental_narthex=true"),
        )
        .await;
        assert_eq!(StatusCode::FORBIDDEN, status, "{endpoint}: {body}");
    }

    for flag in ["", "&experimental_narthex=false"] {
        for (endpoint, path) in endpoints {
            let (status, body) = get(
                &client,
                &format!("{path}?match[]=nx_flat&start=1&end=10{flag}"),
            )
            .await;
            assert_eq!(StatusCode::OK, status, "{endpoint}: {body}");
            let expected = match endpoint {
                "labels" => json!({"status": "success", "data": ["__name__", "job", "region"]}),
                "series" => json!({
                    "status": "success",
                    "data": [{"__name__": "nx_flat", "job": "flat", "region": "region_a"}],
                }),
                "label values" => json!({"status": "success", "data": ["flat"]}),
                _ => unreachable!(),
            };
            assert_eq!(
                expected,
                serde_json::from_str::<Value>(&body).unwrap(),
                "{endpoint}: {body}"
            );
        }
    }

    // Authorization sees the named target before a contradictory matcher can
    // collapse it to an empty result.
    for path in [
        "/v1/prometheus/api/v1/labels",
        "/v1/prometheus/api/v1/series",
    ] {
        let (status, body) = get(
            &client,
            &format!(
                r#"{path}?match[]={{__name__="nx_requests",__name__!="nx_requests",job="demo"}}&start=1&end=10&experimental_narthex=true"#
            ),
        )
        .await;
        assert_eq!(StatusCode::FORBIDDEN, status, "{path}: {body}");
    }

    prom_write(
        &client,
        "/v1/prometheus/write?physical_table=nx_phy&experimental_narthex=true",
        vec![
            prom_series(
                "nx_errors",
                &[("job", "demo"), ("zone", "zone_a")],
                3.0,
                2000,
            ),
            prom_series(
                "nx_latency",
                &[("job", "demo"), ("region", "region_a")],
                4.0,
                3000,
            ),
        ],
    )
    .await;

    let res = execute_sql(&client, "CREATE DATABASE denied_schema").await;
    assert_eq!(StatusCode::OK, res.status(), "{}", res.text().await);
    prom_write(
        &client,
        "/v1/prometheus/write?db=denied_schema&physical_table=denied_phy&experimental_narthex=true",
        vec![prom_series("nx_hidden", &[("job", "hidden")], 5.0, 1000)],
    )
    .await;

    let mut permitted_series = vec![
        label_map(&[
            ("__name__", "nx_errors"),
            ("job", "demo"),
            ("zone", "zone_a"),
        ]),
        label_map(&[
            ("__name__", "nx_latency"),
            ("job", "demo"),
            ("region", "region_a"),
        ]),
    ];
    permitted_series.sort();

    // `x_greptime_database` is an ordinary label matcher in PromQL, not a
    // schema selector: it reads the missing empty value and never routes to a
    // schema.
    let (status, body) = get(
        &client,
        r#"/v1/prometheus/api/v1/series?match[]={job="demo",x_greptime_database="public"}&start=1&end=10&experimental_narthex=true"#,
    )
    .await;
    assert_eq!(StatusCode::OK, status, "{body}");
    assert_eq!(
        no_values,
        serde_json::from_str::<Value>(&body).unwrap(),
        "{body}"
    );
    let (status, body) = get(
        &client,
        r#"/v1/prometheus/api/v1/series?match[]={job="demo",x_greptime_database=""}&start=1&end=10&experimental_narthex=true"#,
    )
    .await;
    assert_eq!(StatusCode::OK, status, "{body}");
    assert_eq!(permitted_series, series_of(&body), "{body}");

    // SchemaRead denial blocks explicit selectors even though table action on
    // the metric is permitted; discovery on the denied schema is dropped rather
    // than resolved against the current schema.
    for alias in ["__schema__", "__database__"] {
        for (endpoint, path) in endpoints {
            let (status, body) = get(
                &client,
                &format!(
                    r#"{path}?match[]=nx_hidden{{{alias}="denied_schema"}}&start=1&end=10&experimental_narthex=true"#
                ),
            )
            .await;
            assert_eq!(StatusCode::FORBIDDEN, status, "{endpoint} {alias}: {body}");
        }
    }
    for (endpoint, path) in endpoints {
        let (status, body) = get(
            &client,
            &format!(
                r#"{path}?match[]=nx_hidden{{x_greptime_database="denied_schema"}}&start=1&end=10&experimental_narthex=true"#
            ),
        )
        .await;
        assert_eq!(StatusCode::OK, status, "{endpoint}: {body}");
        assert_eq!(
            no_values,
            serde_json::from_str::<Value>(&body).unwrap(),
            "{endpoint}: {body}"
        );
    }
    for alias in ["__schema__", "__database__", "x_greptime_database"] {
        let (status, body) = get(
            &client,
            &format!(
                r#"/v1/prometheus/api/v1/series?match[]={{{alias}="denied_schema",job=~"demo|hidden"}}&start=1&end=10&experimental_narthex=true"#
            ),
        )
        .await;
        assert_eq!(StatusCode::OK, status, "{alias}: {body}");
        assert_eq!(
            no_values,
            serde_json::from_str::<Value>(&body).unwrap(),
            "{alias}: {body}"
        );
    }
    for alias in ["__database__", "__schema__", "x_greptime_database"] {
        let (status, body) = get(
            &client,
            &format!(
                "/v1/prometheus/api/v1/label/{alias}/values?db=denied_schema&experimental_narthex=true"
            ),
        )
        .await;
        assert_eq!(StatusCode::OK, status, "{alias}: {body}");
        assert_eq!(
            r#"{"status":"success","data":["public"]}"#, body,
            "{alias}: {body}"
        );
    }

    let check_permitted_discovery = async |client: &TestClient| {
        let (status, body) = get(
            client,
            r#"/v1/prometheus/api/v1/series?match[]={job="demo"}&start=1&end=10&experimental_narthex=true"#,
        )
        .await;
        assert_eq!(StatusCode::OK, status, "{body}");
        assert_eq!(permitted_series, series_of(&body), "{body}");

        let (status, body) = get(
            client,
            r#"/v1/prometheus/api/v1/labels?match[]={job="demo"}&start=1&end=10&experimental_narthex=true"#,
        )
        .await;
        assert_eq!(StatusCode::OK, status, "{body}");
        assert_eq!(
            json!({"status": "success", "data": ["__name__", "job", "region", "zone"]}),
            serde_json::from_str::<Value>(&body).unwrap(),
            "{body}"
        );

        for (path, expected) in [
            (
                r#"/v1/prometheus/api/v1/label/__name__/values?match[]={__name__=~"nx_.*"}&start=1&end=10&experimental_narthex=true"#,
                json!({"status": "success", "data": ["nx_errors", "nx_latency"]}),
            ),
            (
                r#"/v1/prometheus/api/v1/label/__name__/values?match[]={job="demo"}&start=1&end=10&experimental_narthex=true"#,
                json!({"status": "success", "data": ["nx_errors", "nx_latency"]}),
            ),
            (
                r#"/v1/prometheus/api/v1/label/__field__/values?experimental_narthex=true"#,
                json!({"status": "success", "data": ["greptime_value"]}),
            ),
            (
                r#"/v1/prometheus/api/v1/label/__database__/values?experimental_narthex=true&start=1&end=10"#,
                json!({"status": "success", "data": ["public"]}),
            ),
            (
                r#"/v1/prometheus/api/v1/label/job/values?match[]={job="demo"}&start=1&end=10&experimental_narthex=true"#,
                json!({"status": "success", "data": ["demo"]}),
            ),
            (
                r#"/v1/prometheus/api/v1/label/pod/values?match[]={job="demo"}&start=1&end=10&experimental_narthex=true"#,
                json!({"status": "success", "data": []}),
            ),
        ] {
            let (status, body) = get(client, path).await;
            assert_eq!(StatusCode::OK, status, "{path}: {body}");
            assert_eq!(
                expected,
                serde_json::from_str::<Value>(&body).unwrap(),
                "{path}: {body}"
            );
        }

        for path in [
            r#"/v1/prometheus/api/v1/labels?match[]={__name__="nx_errors",__name__!="nx_errors",job="demo"}&start=1&end=10&experimental_narthex=true"#,
            r#"/v1/prometheus/api/v1/series?match[]={__name__="nx_errors",__name__!="nx_errors",job="demo"}&start=1&end=10&experimental_narthex=true"#,
        ] {
            let (status, body) = get(client, path).await;
            assert_eq!(StatusCode::OK, status, "{path}: {body}");
            assert_eq!(
                no_values,
                serde_json::from_str::<Value>(&body).unwrap(),
                "{path}: {body}"
            );
        }
    };

    check_permitted_discovery(&client).await;
    flush_table(&client, "nx_requests").await;
    check_permitted_discovery(&client).await;

    write_companion(
        &client,
        "/v1/prometheus/write?physical_table=nx_phy",
        "nx_duration_hist",
        None,
        true,
    )
    .await;
    let path = r#"/v1/prometheus/api/v1/label/__name__/values?match[]={__name__=~"nx_(requests|duration_hist)"}&experimental_narthex=true"#;
    let (status, body) = get(&client, path).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(
        serde_json::from_str::<Value>(&body).unwrap()["data"],
        json!(["nx_duration_hist"])
    );
    write_companion(
        &client,
        "/v1/prometheus/write?physical_table=nx_phy",
        "nx_denied_hist",
        Some("nx_allowed_float"),
        true,
    )
    .await;
    for (pattern, name, label, value, hidden, labels) in [
        (
            "nx_(requests|duration_hist)",
            "nx_duration_hist",
            "bucket",
            "fast",
            "pod",
            json!(["__name__", "bucket", "job"]),
        ),
        (
            "nx_(allowed_float|denied_hist)",
            "nx_allowed_float",
            "pod",
            "west",
            "bucket",
            json!(["__name__", "job", "pod"]),
        ),
    ] {
        for (route, expected) in [
            (
                "series".to_string(),
                json!([label_map(&[
                    ("__name__", name),
                    ("job", "api"),
                    (label, value)
                ])]),
            ),
            ("labels".to_string(), labels),
            (format!("label/{label}/values"), json!([value])),
            (format!("label/{hidden}/values"), json!([])),
            ("label/__name__/values".to_string(), json!([name])),
        ] {
            let path = format!(
                r#"/v1/prometheus/api/v1/{route}?match[]={{__name__=~"{pattern}"}}&start=0&end=10&experimental_narthex=true"#
            );
            let (status, body) = get(&client, &path).await;
            assert_eq!(status, StatusCode::OK, "{body}");
            assert_eq!(
                serde_json::from_str::<Value>(&body).unwrap()["data"],
                expected,
                "{route} {body}"
            );
        }
    }
    instance.guard.remove_all().await;
}

/// A Prometheus write interceptor that redirects every remote write to the
/// `tenant_redirect` schema, like a per-tenant redirection: the incoming
/// context targets `public` while the destination tables live elsewhere.
struct PromSchemaRedirectInterceptor;

impl servers::interceptor::PromStoreProtocolInterceptor for PromSchemaRedirectInterceptor {
    type Error = servers::error::Error;

    fn pre_write(
        &self,
        _write_req: &RowInsertRequests,
        ctx: QueryContextRef,
    ) -> servers::error::Result<()> {
        ctx.set_current_schema("tenant_redirect");
        Ok(())
    }

    fn pre_write_exemplars(
        &self,
        _exemplars: &operator::insert::ExemplarBatch,
        ctx: QueryContextRef,
    ) -> servers::error::Result<()> {
        ctx.set_current_schema("tenant_redirect");
        Ok(())
    }
}

async fn setup_redirecting_batched_prom_app(
    store_type: StorageType,
    name: &str,
) -> (TestClient, TestGuard) {
    let plugins = Plugins::default();
    plugins.insert::<servers::interceptor::PromStoreProtocolInterceptorRef<servers::error::Error>>(
        Arc::new(PromSchemaRedirectInterceptor),
    );
    let standalone = tests_integration::standalone::GreptimeDbStandaloneBuilder::new(name)
        .with_default_store_type(store_type)
        .with_plugin(plugins)
        .build()
        .await;
    let server = build_test_prom_server(standalone.fe_instance().clone(), true, None)
        .with_greptime_config_options(standalone.opts.datanode_options().to_toml().unwrap())
        .build();
    let client = TestClient::new(server.build(server.make_app()).unwrap()).await;
    (client, standalone.guard)
}

async fn create_redirect_schema_with_microsecond_table(client: &TestClient, table: &str) {
    for sql in [
        "create database if not exists tenant_redirect",
        "CREATE TABLE tenant_redirect.phy_us \
         (ts timestamp(6) time index, val double, host string primary key) \
         engine=metric with ('physical_metric_table' = 'true')",
        &format!(
            "CREATE TABLE tenant_redirect.{table} \
             (ts timestamp(6) time index, val double, host string primary key) \
             engine=metric with ('on_physical_table' = 'phy_us')"
        ),
    ] {
        let res = client
            .get(format!("/v1/sql?sql={sql}").as_str())
            .send()
            .await;
        assert_eq!(res.status(), StatusCode::OK, "setup: {sql}");
    }
}

/// Regression test: with batching enabled and a pre_write interceptor that
/// redirects the context to a schema holding same-named non-millisecond
/// tables, the bulk eligibility must be evaluated against the redirected
/// destinations (after preflight) and fall back to the ordinary insert path
/// instead of failing in the bulk encode.
pub async fn test_prometheus_remote_write_batched_interceptor_time_index_units(
    store_type: StorageType,
) {
    common_telemetry::init_default_ut_logging();
    let (client, mut guard) =
        setup_redirecting_batched_prom_app(store_type, "prom_rw_batched_interceptor_units").await;
    create_redirect_schema_with_microsecond_table(&client, "intercept_metric").await;

    let write_request = WriteRequest {
        timeseries: vec![TimeSeries {
            labels: vec![
                Label {
                    name: prom_store::METRIC_NAME_LABEL.to_string(),
                    value: "intercept_metric".to_string(),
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
        }],
        ..Default::default()
    };
    let compressed = prom_store::snappy_compress(&write_request.encode_to_vec()).unwrap();
    let res = client
        .post("/v1/prometheus/write")
        .header("Content-Encoding", "snappy")
        .body(compressed)
        .send()
        .await;
    assert_eq!(res.status(), StatusCode::NO_CONTENT);

    validate_data(
        "prom_rw_batched_interceptor_units",
        &client,
        "SELECT COUNT(*) FROM tenant_redirect.intercept_metric",
        "[[1]]",
    )
    .await;

    guard.remove_all().await;
}

/// The v2 variant of the interceptor regression test: a mixed samples-plus-
/// histograms request whose existing sample destination lives in the
/// redirected schema with a microsecond time index must fall back to the
/// ordinary insert path (both series land), not fail in the bulk encode.
pub async fn test_prometheus_remote_write_v2_batched_interceptor_time_index_units(
    store_type: StorageType,
) {
    common_telemetry::init_default_ut_logging();
    let (client, mut guard) =
        setup_redirecting_batched_prom_app(store_type, "prom_rw_v2_batched_interceptor_units")
            .await;
    create_redirect_schema_with_microsecond_table(&client, "v2_mixed_sample").await;

    // One sample series targeting the existing microsecond table, plus one
    // histogram series for a new (millisecond) table.
    let mut symbols = vec![String::new()];
    let mut symbol = |value: &str| {
        symbols.push(value.to_string());
        (symbols.len() - 1) as u32
    };
    let name_ref = symbol("__name__");
    let sample_ref = symbol("v2_mixed_sample");
    let job_ref = symbol("job");
    let demo_ref = symbol("demo");
    let name_ref2 = symbol("__name__");
    let histo_ref = symbol("v2_mixed_histo");
    let request = RemoteWriteV2Request {
        symbols,
        timeseries: vec![
            RemoteWriteV2TimeSeries {
                labels_refs: vec![name_ref, sample_ref, job_ref, demo_ref],
                samples: vec![RemoteWriteV2Sample {
                    value: 1.0,
                    timestamp: 1000,
                    start_timestamp: 0,
                }],
                ..Default::default()
            },
            RemoteWriteV2TimeSeries {
                labels_refs: vec![name_ref2, histo_ref, job_ref, demo_ref],
                histograms: vec![Histogram {
                    count: Some(Count::CountInt(1)),
                    sum: 1.0,
                    positive_spans: vec![BucketSpan {
                        offset: 0,
                        length: 1,
                    }],
                    positive_deltas: vec![1],
                    timestamp: 1000,
                    start_timestamp: 1000,
                    ..Default::default()
                }],
                ..Default::default()
            },
        ],
    };
    let compressed = prom_store::snappy_compress(&request.encode_to_vec()).unwrap();
    let res = client
        .post("/v1/prometheus/write")
        .header(
            "Content-Type",
            "application/x-protobuf;proto=io.prometheus.write.v2.Request",
        )
        .header("Content-Encoding", "snappy")
        .body(compressed)
        .send()
        .await;
    assert_eq!(res.status(), StatusCode::NO_CONTENT);

    validate_data(
        "prom_rw_v2_batched_interceptor_units",
        &client,
        "SELECT COUNT(*) FROM tenant_redirect.v2_mixed_sample",
        "[[1]]",
    )
    .await;
    validate_data(
        "prom_rw_v2_batched_interceptor_units",
        &client,
        "SELECT COUNT(*) FROM tenant_redirect.v2_mixed_histo",
        "[[1]]",
    )
    .await;

    guard.remove_all().await;
}

/// Covers the batched (pending-rows-batcher) Prometheus remote write path, which
/// bypasses `PromStoreProtocolHandler::write`. Verifies the metric table is created
/// asynchronously and still carries the Prometheus semantic identity stamped on the
/// shared request context.
/// Regression test for <https://github.com/GreptimeTeam/greptimedb/issues/9342>:
/// prometheus remote write uses the logical batcher against a physical
/// metric table pre-created with a microsecond time index; the millisecond
/// samples are widened to the physical table's unit during batch alignment.
pub async fn test_prometheus_remote_write_batched_microsecond_physical_table(
    store_type: StorageType,
) {
    common_telemetry::init_default_ut_logging();
    let (app, mut guard) = setup_test_prom_app_with_frontend_batched(
        store_type,
        "prometheus_remote_write_batched_us_physical",
    )
    .await;
    let client = TestClient::new(app).await;

    // Pre-create the default physical metric table with a microsecond time
    // index before any remote write, so the batched bulk path must handle it.
    let res = client
        .get(
            "/v1/sql?db=public&sql=CREATE TABLE greptime_physical_table \
             (greptime_timestamp TIMESTAMP(6) NOT NULL, greptime_value DOUBLE NULL, \
             TIME INDEX (greptime_timestamp)) \
             ENGINE = metric WITH ('physical_metric_table' = 'true')",
        )
        .send()
        .await;
    assert_eq!(res.status(), StatusCode::OK);

    let write_request = WriteRequest {
        timeseries: vec![prom_store::mock_timeseries()[0].clone()],
        ..Default::default()
    };
    let serialized_request = write_request.encode_to_vec();
    let compressed_request =
        prom_store::snappy_compress(&serialized_request).expect("failed to encode snappy");

    // submit_build_and_align counts every batcher submission in both
    // acknowledgement modes, so the stored-value assertions below cannot be
    // satisfied by a silent fallback to ordinary insertion.
    let submissions = servers::metrics::PENDING_ROWS_BATCH_INGEST_STAGE_ELAPSED
        .with_label_values(&["submit_build_and_align"]);
    let before = submissions.get_sample_count();

    let res = client
        .post("/v1/prometheus/write")
        .header("Content-Encoding", "snappy")
        .body(compressed_request)
        .send()
        .await;
    assert_eq!(res.status(), StatusCode::NO_CONTENT);
    assert_eq!(
        submissions.get_sample_count() - before,
        1,
        "non-millisecond physical tables must use the logical batcher"
    );

    // metric1 samples are 1.0@1000ms and 2.0@2000ms; on the microsecond
    // physical table they must be stored as 1_000_000us and 2_000_000us.
    wait_for_data(
        &client,
        "select greptime_timestamp, greptime_value from metric1 order by greptime_timestamp",
        "[[1000000,1.0],[2000000,2.0]]",
    )
    .await;

    guard.remove_all().await;
}

/// Regression test for the per-series physical-table selection conflict:
/// one remote-write request containing the same metric under two different
/// physical-table selections must fall back to the ordinary insert path —
/// both when the destination table already exists (bound to one of the two
/// physicals) and when it is missing (conflicting creations). A consistent
/// selection must still use the batcher.
pub async fn test_prometheus_remote_write_batched_conflicting_physical_selections(
    store_type: StorageType,
) {
    common_telemetry::init_default_ut_logging();
    let (app, mut guard) = setup_test_prom_app_with_frontend_batched(
        store_type,
        "prom_rw_batched_conflicting_physicals",
    )
    .await;
    let client = TestClient::new(app).await;

    let res = client
        .get(
            "/v1/sql?db=public&sql=CREATE TABLE p1              (greptime_timestamp TIMESTAMP(6) NOT NULL, greptime_value DOUBLE NULL,              TIME INDEX (greptime_timestamp))              ENGINE = metric WITH ('physical_metric_table' = 'true')",
        )
        .send()
        .await;
    assert_eq!(res.status(), StatusCode::OK);
    // An existing logical table bound to p1.
    let res = client
        .get(
            "/v1/sql?db=public&sql=CREATE TABLE conflict_existing              (greptime_timestamp TIMESTAMP(6) NOT NULL, greptime_value DOUBLE NULL,              \"job\" STRING NULL, TIME INDEX (greptime_timestamp), PRIMARY KEY (\"job\"))              ENGINE = metric WITH ('on_physical_table' = 'p1')",
        )
        .send()
        .await;
    assert_eq!(res.status(), StatusCode::OK);

    let write = |metric: &str, job: &str, physical: Option<&str>, value: f64| {
        let mut labels = vec![
            Label {
                name: prom_store::METRIC_NAME_LABEL.to_string(),
                value: metric.to_string(),
            },
            Label {
                name: "job".to_string(),
                value: job.to_string(),
            },
        ];
        if let Some(physical) = physical {
            labels.push(Label {
                name: "x_greptime_physical_table".to_string(),
                value: physical.to_string(),
            });
        }
        TimeSeries {
            labels,
            samples: vec![Sample {
                value,
                timestamp: 1000,
            }],
            ..Default::default()
        }
    };
    let send = |timeseries: Vec<TimeSeries>| {
        let write_request = WriteRequest {
            timeseries,
            ..Default::default()
        };
        prom_store::snappy_compress(&write_request.encode_to_vec()).unwrap()
    };

    let submissions = servers::metrics::PENDING_ROWS_BATCH_INGEST_STAGE_ELAPSED
        .with_label_values(&["submit_build_and_align"]);

    // Existing destination under two different selections: the batch must
    // fall back (the batch for the unbound selection would otherwise write
    // through the default physical's regions), and both series land on the
    // bound physical.
    let before = submissions.get_sample_count();
    let res = client
        .post("/v1/prometheus/write")
        .header("Content-Encoding", "snappy")
        .body(send(vec![
            write("conflict_existing", "a", Some("p1"), 1.0),
            write("conflict_existing", "b", None, 2.0),
        ]))
        .send()
        .await;
    assert_eq!(res.status(), StatusCode::NO_CONTENT);
    assert_eq!(
        submissions.get_sample_count() - before,
        0,
        "conflicting selections for an existing table must fall back"
    );
    wait_for_data(
        &client,
        "select count(*), sum(greptime_value) from conflict_existing",
        "[[2,3.0]]",
    )
    .await;

    // Missing destination under two different selections: conflicting
    // creations must also fall back, and both series must be visible
    // through the created table.
    let before = submissions.get_sample_count();
    let res = client
        .post("/v1/prometheus/write")
        .header("Content-Encoding", "snappy")
        .body(send(vec![
            write("conflict_fresh", "a", Some("p1"), 1.0),
            write("conflict_fresh", "b", None, 2.0),
        ]))
        .send()
        .await;
    assert_eq!(res.status(), StatusCode::NO_CONTENT);
    assert_eq!(
        submissions.get_sample_count() - before,
        0,
        "conflicting selections for a missing table must fall back"
    );
    wait_for_data(
        &client,
        "select count(*), sum(greptime_value) from conflict_fresh",
        "[[2,3.0]]",
    )
    .await;

    // A consistent selection still uses the batcher.
    let before = submissions.get_sample_count();
    let res = client
        .post("/v1/prometheus/write")
        .header("Content-Encoding", "snappy")
        .body(send(vec![
            write("consistent_fresh", "a", Some("p1"), 1.0),
            write("consistent_fresh", "b", Some("p1"), 2.0),
        ]))
        .send()
        .await;
    assert_eq!(res.status(), StatusCode::NO_CONTENT);
    assert_eq!(
        submissions.get_sample_count() - before,
        1,
        "a consistent selection must use the logical batcher"
    );
    wait_for_data(
        &client,
        "select count(*), sum(greptime_value) from consistent_fresh",
        "[[2,3.0]]",
    )
    .await;

    guard.remove_all().await;
}

pub async fn test_prometheus_remote_write_batched(store_type: StorageType) {
    common_telemetry::init_default_ut_logging();
    let (app, mut guard) =
        setup_test_prom_app_with_frontend_batched(store_type, "prometheus_remote_write_batched")
            .await;
    let client = TestClient::new(app).await;

    let write_request = WriteRequest {
        timeseries: prom_store::mock_timeseries(),
        ..Default::default()
    };
    let serialized_request = write_request.encode_to_vec();
    let compressed_request =
        prom_store::snappy_compress(&serialized_request).expect("failed to encode snappy");

    let res = client
        .post("/v1/prometheus/write")
        .header("Content-Encoding", "snappy")
        .body(compressed_request)
        .send()
        .await;
    assert_eq!(res.status(), StatusCode::NO_CONTENT);

    // The batcher flushes asynchronously, so poll until the table exists and carries
    // the semantic identity (signal_type/source/metadata_quality).
    wait_for_data(
        &client,
        "select count(*) from information_schema.tables where table_name = 'metric2' \
         and create_options like '%greptime.semantic.signal_type=metric%' \
         and create_options like '%greptime.semantic.source=prometheus%' \
         and create_options like '%greptime.semantic.metric.metadata_quality=inferred%'",
        "[[1]]",
    )
    .await;

    // The batched path bypasses the operator's auto-create: v2 per-series
    // metadata must reach its table options through the batch create too.
    let mut write_request = remote_write_v2::request_with_labels_and_samples(
        vec![
            (
                prom_store::METRIC_NAME_LABEL,
                "remote_write_batched_typed_total",
            ),
            ("job", "api"),
        ],
        vec![RemoteWriteV2Sample {
            value: 1.0,
            timestamp: 1000,
            start_timestamp: 0,
        }],
    );
    let unit_ref = write_request.symbols.len() as u32;
    write_request.symbols.push("bytes".to_string());
    write_request.timeseries[0].metadata = Some(RemoteWriteV2Metadata {
        r#type: RemoteWriteV2MetricType::Gauge as i32,
        help_ref: 0,
        unit_ref,
    });
    let compressed_request = prom_store::snappy_compress(&write_request.encode_to_vec())
        .expect("failed to encode snappy");
    let res = client
        .post("/v1/prometheus/write")
        .header("Content-Encoding", "snappy")
        .header(
            "Content-Type",
            "application/x-protobuf;proto=io.prometheus.write.v2.Request",
        )
        .body(compressed_request)
        .send()
        .await;
    assert_eq!(res.status(), StatusCode::NO_CONTENT);

    wait_for_data(
        &client,
        "select count(*) from information_schema.tables where table_name = 'remote_write_batched_typed_total' \
         and create_options like '%greptime.semantic.metric.type=gauge%' \
         and create_options like '%greptime.semantic.metric.unit=By%' \
         and create_options like '%greptime.semantic.metric.metadata_quality=declared%'",
        "[[1]]",
    )
    .await;

    guard.remove_all().await;
}

pub async fn test_prometheus_remote_special_labels(store_type: StorageType) {
    common_telemetry::init_default_ut_logging();
    let (app, mut guard) =
        setup_test_prom_app_with_frontend(store_type, "test_prometheus_remote_special_labels")
            .await;
    let client = TestClient::new(app).await;

    // write snappy encoded data
    let write_request = WriteRequest {
        timeseries: prom_store::mock_timeseries_special_labels(),
        ..Default::default()
    };
    let serialized_request = write_request.encode_to_vec();
    let compressed_request =
        prom_store::snappy_compress(&serialized_request).expect("failed to encode snappy");

    // create databases
    let res = client
        .post("/v1/sql?sql=create database idc3")
        .header("Content-Type", "application/x-www-form-urlencoded")
        .send()
        .await;
    assert_eq!(res.status(), StatusCode::OK);
    let res = client
        .post("/v1/sql?sql=create database idc4")
        .header("Content-Type", "application/x-www-form-urlencoded")
        .send()
        .await;
    assert_eq!(res.status(), StatusCode::OK);

    // write data
    let res = client
        .post("/v1/prometheus/write")
        .header("Content-Encoding", "snappy")
        .body(compressed_request)
        .send()
        .await;
    assert_eq!(res.status(), StatusCode::NO_CONTENT);

    // test idc3
    let expected = "[[\"f1\"],[\"idc3_lo_table\"]]";
    validate_data(
        "test_prometheus_remote_special_labels_idc3",
        &client,
        "show tables from idc3;",
        expected,
    )
    .await;
    let expected = "[[\"idc3_lo_table\",\"CREATE TABLE IF NOT EXISTS \\\"idc3_lo_table\\\" (\\n  \\\"greptime_timestamp\\\" TIMESTAMP(3) NOT NULL,\\n  \\\"greptime_value\\\" DOUBLE NULL,\\n  TIME INDEX (\\\"greptime_timestamp\\\")\\n)\\n\\nENGINE=metric\\nWITH(\\n  \'comment\' = 'Created on insertion',\\n  'greptime.semantic.metric.metadata_quality' = 'inferred',\\n  'greptime.semantic.signal_type' = 'metric',\\n  'greptime.semantic.source' = 'prometheus',\\n  'greptime.semantic.source_version' = '1.0',\\n  on_physical_table = 'f1'\\n)\"]]";
    validate_data(
        "test_prometheus_remote_special_labels_idc3_show_create_table",
        &client,
        "show create table idc3.idc3_lo_table",
        expected,
    )
    .await;
    let expected = "[[3000,42.0]]";
    validate_data(
        "test_prometheus_remote_special_labels_idc3_select",
        &client,
        "select * from idc3.idc3_lo_table",
        expected,
    )
    .await;

    // test idc4
    let expected = "[[\"f2\"],[\"idc4_local_table\"]]";
    validate_data(
        "test_prometheus_remote_special_labels_idc4",
        &client,
        "show tables from idc4;",
        expected,
    )
    .await;
    let expected = "[[\"idc4_local_table\",\"CREATE TABLE IF NOT EXISTS \\\"idc4_local_table\\\" (\\n  \\\"greptime_timestamp\\\" TIMESTAMP(3) NOT NULL,\\n  \\\"greptime_value\\\" DOUBLE NULL,\\n  TIME INDEX (\\\"greptime_timestamp\\\")\\n)\\n\\nENGINE=metric\\nWITH(\\n  \'comment\' = 'Created on insertion',\\n  'greptime.semantic.metric.metadata_quality' = 'inferred',\\n  'greptime.semantic.signal_type' = 'metric',\\n  'greptime.semantic.source' = 'prometheus',\\n  'greptime.semantic.source_version' = '1.0',\\n  on_physical_table = 'f2'\\n)\"]]";
    validate_data(
        "test_prometheus_remote_special_labels_idc4_show_create_table",
        &client,
        "show create table idc4.idc4_local_table",
        expected,
    )
    .await;
    let expected = "[[4000,99.0]]";
    validate_data(
        "test_prometheus_remote_special_labels_idc4_select",
        &client,
        "select * from idc4.idc4_local_table",
        expected,
    )
    .await;

    guard.remove_all().await;
}

pub async fn test_prometheus_remote_write_with_ttl_hint(store_type: StorageType) {
    common_telemetry::init_default_ut_logging();
    let (app, mut guard) =
        setup_test_prom_app_with_frontend(store_type, "test_prometheus_remote_write_ttl_hint")
            .await;
    let client = TestClient::new(app).await;

    // write snappy encoded data with an ingest TTL hint
    let write_request = WriteRequest {
        timeseries: vec![TimeSeries {
            labels: vec![
                Label {
                    name: prom_store::METRIC_NAME_LABEL.to_string(),
                    value: "ttl_hint_metric".to_string(),
                },
                Label {
                    name: "host".to_string(),
                    value: "host1".to_string(),
                },
            ],
            samples: vec![Sample {
                value: 1.0f64,
                timestamp: 1664370459457,
            }],
            ..Default::default()
        }],
        ..Default::default()
    };
    let serialized_request = write_request.encode_to_vec();
    let compressed_request =
        prom_store::snappy_compress(&serialized_request).expect("failed to encode snappy");

    let res = client
        .post("/v1/prometheus/write")
        .header("Content-Encoding", "snappy")
        .header("x-greptime-hints", "ttl=7d")
        .body(compressed_request)
        .send()
        .await;
    assert_eq!(res.status(), StatusCode::NO_CONTENT);

    // The hinted ingestion path must be usable end to end.
    let expected = "[[1664370459457,1.0,\"host1\"]]";
    validate_data(
        "test_prometheus_remote_write_ttl_hint_select",
        &client,
        "select * from ttl_hint_metric",
        expected,
    )
    .await;

    // The automatically created physical metric table carries the retention TTL hint.
    let res = client
        .get("/v1/sql?sql=show create table greptime_physical_table")
        .send()
        .await;
    assert_eq!(res.status(), StatusCode::OK);
    let resp = res.text().await;
    assert!(
        resp.contains("ttl = '7d'") || resp.contains("ttl = '7days'"),
        "expected ttl = '7d' in SHOW CREATE TABLE output for physical table, got: {resp}"
    );

    // The logical table must not inherit the retention TTL in create_options.
    let res = client
        .get("/v1/sql?sql=select create_options from information_schema.tables where table_name = 'ttl_hint_metric'")
        .send()
        .await;
    assert_eq!(res.status(), StatusCode::OK);
    let resp = res.text().await;
    assert!(
        !resp.contains("ttl"),
        "did not expect retention ttl in create_options for logical table, got: {resp}"
    );

    // When the physical table already exists, the retention hint applies only on creation
    // and is ignored on subsequent writes, returning 204 without altering physical table TTL.
    let write_request = WriteRequest {
        timeseries: vec![TimeSeries {
            labels: vec![
                Label {
                    name: prom_store::METRIC_NAME_LABEL.to_string(),
                    value: "ttl_hint_metric_again".to_string(),
                },
                Label {
                    name: "host".to_string(),
                    value: "host2".to_string(),
                },
            ],
            samples: vec![Sample {
                value: 2.0f64,
                timestamp: 1664370459458,
            }],
            ..Default::default()
        }],
        ..Default::default()
    };
    let compressed_request = prom_store::snappy_compress(&write_request.encode_to_vec())
        .expect("failed to encode snappy");
    let res = client
        .post("/v1/prometheus/write")
        .header("Content-Encoding", "snappy")
        .header("x-greptime-hints", "ttl=1d")
        .body(compressed_request)
        .send()
        .await;
    assert_eq!(res.status(), StatusCode::NO_CONTENT);

    // The physical table's TTL remains unchanged.
    let res = client
        .get("/v1/sql?sql=show create table greptime_physical_table")
        .send()
        .await;
    assert_eq!(res.status(), StatusCode::OK);
    let resp = res.text().await;
    assert!(
        resp.contains("ttl = '7d'") || resp.contains("ttl = '7days'"),
        "expected ttl = '7d' in SHOW CREATE TABLE output for physical table to remain unchanged, got: {resp}"
    );

    guard.remove_all().await;
}

pub async fn test_prometheus_remote_write_with_pipeline(store_type: StorageType) {
    common_telemetry::init_default_ut_logging();
    let (app, mut guard) =
        setup_test_prom_app_with_frontend(store_type, "prometheus_remote_write_with_pipeline")
            .await;
    let client = TestClient::new(app).await;

    // write snappy encoded data
    let write_request = WriteRequest {
        timeseries: prom_store::mock_timeseries(),
        ..Default::default()
    };
    let serialized_request = write_request.encode_to_vec();
    let compressed_request =
        prom_store::snappy_compress(&serialized_request).expect("failed to encode snappy");

    let res = client
        .post("/v1/prometheus/write")
        .header("Content-Encoding", "snappy")
        .header("x-greptime-log-pipeline-name", "greptime_identity")
        .body(compressed_request)
        .send()
        .await;
    assert_eq!(res.status(), StatusCode::NO_CONTENT);

    let expected = "[[\"demo\"],[\"demo_metrics\"],[\"demo_metrics_with_nanos\"],[\"greptime_physical_table\"],[\"metric1\"],[\"metric2\"],[\"metric3\"],[\"mito\"],[\"multi_labels\"],[\"numbers\"],[\"phy\"],[\"phy2\"],[\"phy_ns\"]]";
    validate_data(
        "prometheus_remote_write_pipeline",
        &client,
        "show tables;",
        expected,
    )
    .await;

    let table_val = "[[1000,3.0,\"z001\",\"test_host1\"],[2000,4.0,\"z001\",\"test_host1\"]]";
    validate_data(
        "prometheus_remote_write_pipeline",
        &client,
        "select * from metric2",
        table_val,
    )
    .await;

    guard.remove_all().await;
}

fn schema_series(schema: &str, value: f64) -> TimeSeries {
    TimeSeries {
        labels: vec![
            Label {
                name: "__name__".to_string(),
                value: "schema_metric".to_string(),
            },
            Label {
                name: "__schema__".to_string(),
                value: schema.to_string(),
            },
            Label {
                name: "instance".to_string(),
                value: "host1".to_string(),
            },
        ],
        samples: vec![Sample {
            value,
            timestamp: 1000,
        }],
        ..Default::default()
    }
}

fn schema_query(schema: Option<&str>) -> Query {
    let mut matchers = vec![LabelMatcher {
        name: "__name__".to_string(),
        value: "schema_metric".to_string(),
        r#type: MatcherType::Eq as i32,
    }];
    if let Some(schema) = schema {
        matchers.push(LabelMatcher {
            name: "__schema__".to_string(),
            value: schema.to_string(),
            r#type: MatcherType::Eq as i32,
        });
    }

    Query {
        start_timestamp_ms: 500,
        end_timestamp_ms: 1500,
        matchers,
        ..Default::default()
    }
}

async fn post_remote_read(client: &TestClient, queries: Vec<Query>) -> ReadResponse {
    let read_request = ReadRequest {
        queries,
        ..Default::default()
    };
    let compressed_request = prom_store::snappy_compress(&read_request.encode_to_vec())
        .expect("failed to encode snappy");

    let response = client
        .post("/v1/prometheus/read")
        .body(compressed_request)
        .send()
        .await;
    assert_eq!(response.status(), StatusCode::OK);

    let response_body = response.bytes().await;
    let decompressed_response = prom_store::snappy_decompress(&response_body).unwrap();
    ReadResponse::decode(decompressed_response.as_slice()).unwrap()
}

async fn post_remote_read_from_schema_a(client: &TestClient, queries: Vec<Query>) -> ReadResponse {
    let read_request = ReadRequest {
        queries,
        ..Default::default()
    };
    let compressed_request = prom_store::snappy_compress(&read_request.encode_to_vec())
        .expect("failed to encode snappy");

    let response = client
        .post("/v1/prometheus/read")
        .header(GREPTIME_DB_HEADER_NAME.clone(), "schema_a")
        .body(compressed_request)
        .send()
        .await;
    assert_eq!(response.status(), StatusCode::OK);

    let response_body = response.bytes().await;
    let decompressed_response = prom_store::snappy_decompress(&response_body).unwrap();
    ReadResponse::decode(decompressed_response.as_slice()).unwrap()
}

fn read_sample_values(read_response: ReadResponse) -> Vec<f64> {
    read_response
        .results
        .into_iter()
        .map(|result| {
            assert_eq!(result.timeseries.len(), 1);
            let timeseries = &result.timeseries[0];
            assert_eq!(timeseries.samples.len(), 1);
            assert_eq!(timeseries.samples[0].timestamp, 1000);
            timeseries.samples[0].value
        })
        .collect()
}

pub async fn test_prometheus_remote_schema_labels(store_type: StorageType) {
    common_telemetry::init_default_ut_logging();
    let (app, mut guard) =
        setup_test_prom_app_with_frontend(store_type, "test_prometheus_remote_schema_labels").await;
    let client = TestClient::new(app).await;

    const SCHEMA_A: &str = "schema_a";
    const SCHEMA_B: &str = "schema_b";

    for schema in [SCHEMA_A, SCHEMA_B] {
        let res = client
            .post(&format!("/v1/sql?sql=create database {schema}"))
            .header("Content-Type", "application/x-www-form-urlencoded")
            .send()
            .await;
        assert_eq!(res.status(), StatusCode::OK);
    }

    // Both series have the same metric, non-schema labels, and timestamp.
    let write_request = WriteRequest {
        timeseries: vec![
            schema_series(SCHEMA_A, 101.0),
            schema_series(SCHEMA_B, 202.0),
        ],
        ..Default::default()
    };
    let compressed_request = prom_store::snappy_compress(&write_request.encode_to_vec())
        .expect("failed to encode snappy");

    let res = client
        .post("/v1/prometheus/write")
        .header("Content-Encoding", "snappy")
        .body(compressed_request)
        .send()
        .await;
    assert_eq!(res.status(), StatusCode::NO_CONTENT);

    // Independent controls establish that each selector resolves its own schema.
    assert_eq!(
        read_sample_values(post_remote_read(&client, vec![schema_query(Some(SCHEMA_A))]).await,),
        vec![101.0]
    );
    assert_eq!(
        read_sample_values(post_remote_read(&client, vec![schema_query(Some(SCHEMA_B))]).await,),
        vec![202.0]
    );

    // Results must stay aligned with the request query order.
    let forward_values = read_sample_values(
        post_remote_read(
            &client,
            vec![schema_query(Some(SCHEMA_A)), schema_query(Some(SCHEMA_B))],
        )
        .await,
    );
    let reverse_values = read_sample_values(
        post_remote_read(
            &client,
            vec![schema_query(Some(SCHEMA_B)), schema_query(Some(SCHEMA_A))],
        )
        .await,
    );
    assert_eq!(
        (forward_values, reverse_values),
        (vec![101.0, 202.0], vec![202.0, 101.0])
    );

    // With request database A, unqualified queries must resolve to A independently.
    let explicit_then_default_values = read_sample_values(
        post_remote_read_from_schema_a(
            &client,
            vec![schema_query(Some(SCHEMA_B)), schema_query(None)],
        )
        .await,
    );
    let default_then_explicit_values = read_sample_values(
        post_remote_read_from_schema_a(
            &client,
            vec![schema_query(None), schema_query(Some(SCHEMA_B))],
        )
        .await,
    );
    assert_eq!(
        (explicit_then_default_values, default_then_explicit_values),
        (vec![202.0, 101.0], vec![101.0, 202.0])
    );

    // write data to unknown schema
    let unknown_schema_series = TimeSeries {
        labels: vec![
            Label {
                name: "__name__".to_string(),
                value: "metric_unknown_schema".to_string(),
            },
            Label {
                name: "__schema__".to_string(),
                value: "unknown_schema".to_string(),
            },
            Label {
                name: "instance".to_string(),
                value: "host2".to_string(),
            },
        ],
        samples: vec![Sample {
            value: 200.0,
            timestamp: 2000,
        }],
        ..Default::default()
    };

    let unknown_write_request = WriteRequest {
        timeseries: vec![unknown_schema_series],
        ..Default::default()
    };
    let serialized_unknown_request = unknown_write_request.encode_to_vec();
    let compressed_unknown_request =
        prom_store::snappy_compress(&serialized_unknown_request).expect("failed to encode snappy");

    // Write data to unknown schema
    let res = client
        .post("/v1/prometheus/write")
        .header("Content-Encoding", "snappy")
        .body(compressed_unknown_request)
        .send()
        .await;
    assert_eq!(res.status(), StatusCode::BAD_REQUEST);

    // Read data from unknown schema
    let unknown_read_request = ReadRequest {
        queries: vec![Query {
            start_timestamp_ms: 1500,
            end_timestamp_ms: 2500,
            matchers: vec![
                LabelMatcher {
                    name: "__name__".to_string(),
                    value: "metric_unknown_schema".to_string(),
                    r#type: MatcherType::Eq as i32,
                },
                LabelMatcher {
                    name: "__schema__".to_string(),
                    value: "unknown_schema".to_string(),
                    r#type: MatcherType::Eq as i32,
                },
            ],
            ..Default::default()
        }],
        ..Default::default()
    };

    let serialized_unknown_read_request = unknown_read_request.encode_to_vec();
    let compressed_unknown_read_request =
        prom_store::snappy_compress(&serialized_unknown_read_request)
            .expect("failed to encode snappy");

    let unknown_result = client
        .post("/v1/prometheus/read")
        .body(compressed_unknown_read_request)
        .send()
        .await;
    assert_eq!(unknown_result.status(), StatusCode::OK);
    let body = prom_store::snappy_decompress(&unknown_result.bytes().await).unwrap();
    let response = ReadResponse::decode(&body[..]).unwrap();
    assert_eq!(response.results.len(), 1);
    assert!(response.results[0].timeseries.is_empty());

    guard.remove_all().await;
}

pub async fn test_vm_proto_remote_write(store_type: StorageType) {
    common_telemetry::init_default_ut_logging();
    let (app, mut guard) =
        setup_test_prom_app_with_frontend(store_type, "vm_proto_remote_write").await;

    // handshake
    let client = TestClient::new(app).await;
    let res = client
        .post("/v1/prometheus/write?get_vm_proto_version=1")
        .send()
        .await;
    assert_eq!(res.status(), StatusCode::OK);
    assert_eq!(res.text().await, "1");

    // write zstd encoded data
    let write_request = WriteRequest {
        timeseries: prom_store::mock_timeseries(),
        ..Default::default()
    };
    let serialized_request = write_request.encode_to_vec();
    let compressed_request =
        zstd::stream::encode_all(&serialized_request[..], 1).expect("Failed to encode zstd");

    let res = client
        .post("/v1/prometheus/write")
        .header("Content-Encoding", "zstd")
        .body(compressed_request)
        .send()
        .await;
    assert_eq!(res.status(), StatusCode::NO_CONTENT);

    // also test fallback logic, vmagent could sent data in wrong content-type
    // we encode it as zstd but send it as snappy
    let compressed_request =
        zstd::stream::encode_all(&serialized_request[..], 1).expect("Failed to encode zstd");

    let res = client
        .post("/v1/prometheus/write")
        .header("Content-Encoding", "snappy")
        .body(compressed_request)
        .send()
        .await;
    assert_eq!(res.status(), StatusCode::NO_CONTENT);

    // reversed
    let compressed_request =
        prom_store::snappy_compress(&serialized_request[..]).expect("Failed to encode snappy");

    let res = client
        .post("/v1/prometheus/write")
        .header("Content-Encoding", "zstd")
        .body(compressed_request)
        .send()
        .await;
    assert_eq!(res.status(), StatusCode::NO_CONTENT);

    guard.remove_all().await;
}

pub async fn test_pipeline_api(store_type: StorageType) {
    common_telemetry::init_default_ut_logging();
    let (app, mut guard) = setup_test_http_app_with_frontend(store_type, "test_pipeline_api").await;

    // handshake
    let client = TestClient::new(app).await;

    let pipeline_body = r#"
processors:
  - date:
      field: time
      formats:
        - "%Y-%m-%d %H:%M:%S%.3f"
      ignore_missing: true

transform:
  - fields:
      - id1
      - id2
    type: int32
    index: inverted
  - fields:
      - logger
    type: string
  - field: type
    type: string
    index: skipping
    tag: true
  - field: log
    type: string
    index: fulltext
    tag: true
  - field: time
    type: time
    index: timestamp
"#;

    // 1. create pipeline
    let res = client
        .post("/v1/pipelines/greptime_guagua")
        .header("Content-Type", "application/x-yaml")
        .body(pipeline_body)
        .send()
        .await;

    assert_eq!(res.status(), StatusCode::BAD_REQUEST);
    assert_eq!(
        res.json::<serde_json::Value>().await["error"]
            .as_str()
            .unwrap(),
        "Invalid request parameter: pipeline_name cannot start with greptime_"
    );

    let res = client
        .post("/v1/pipelines/test")
        .header("Content-Type", "application/x-yaml")
        .body(pipeline_body)
        .send()
        .await;

    assert_eq!(res.status(), StatusCode::OK);

    let content = res.text().await;

    let content = serde_json::from_str(&content);
    assert!(content.is_ok());
    //  {"execution_time_ms":13,"pipelines":[{"name":"test","version":"2024-07-04 08:31:00.987136"}]}
    let content: Value = content.unwrap();

    let execution_time = content.get("execution_time_ms");
    assert!(execution_time.unwrap().is_number());
    let pipelines = content.get("pipelines");
    let pipelines = pipelines.unwrap().as_array().unwrap();
    assert_eq!(pipelines.len(), 1);
    let pipeline = pipelines.first().unwrap();
    assert_eq!(pipeline.get("name").unwrap(), "test");

    let version_str = pipeline
        .get("version")
        .unwrap()
        .as_str()
        .unwrap()
        .to_string();
    let encoded_ver_str: String =
        url::form_urlencoded::byte_serialize(version_str.as_bytes()).collect();

    // get pipeline
    let res = client
        .get(format!("/v1/pipelines/test?version={}", encoded_ver_str).as_str())
        .send()
        .await;

    assert_eq!(res.status(), StatusCode::OK);

    let content = res.text().await;
    let content = serde_json::from_str(&content);
    let content: Value = content.unwrap();
    let pipeline_yaml = content
        .get("pipelines")
        .unwrap()
        .as_array()
        .unwrap()
        .first()
        .unwrap()
        .get("pipeline")
        .unwrap()
        .as_str()
        .unwrap();
    let docs = YamlLoader::load_from_str(pipeline_yaml).unwrap();
    let body_yaml = YamlLoader::load_from_str(pipeline_body).unwrap();
    assert_eq!(docs, body_yaml);

    // Do not specify version, get the latest version
    let res = client.get("/v1/pipelines/test").send().await;
    assert_eq!(res.status(), StatusCode::OK);

    let content = res.text().await;
    let content = serde_json::from_str(&content);
    let content: Value = content.unwrap();
    let pipeline_yaml = content
        .get("pipelines")
        .unwrap()
        .as_array()
        .unwrap()
        .first()
        .unwrap()
        .get("pipeline")
        .unwrap()
        .as_str()
        .unwrap();
    let docs = YamlLoader::load_from_str(pipeline_yaml).unwrap();
    assert_eq!(docs, body_yaml);

    // 2. write data
    let data_body = r#"
[
  {
    "id1": "2436",
    "id2": "2528",
    "logger": "INTERACT.MANAGER",
    "type": "I",
    "time": "2024-05-25 20:16:37.217",
    "log": "ClusterAdapter:enter sendTextDataToCluster\\n"
  }
]
"#;
    let res = client
        .post("/v1/ingest?db=public&table=logs1&pipeline_name=test")
        .header("Content-Type", "application/json")
        .body(data_body)
        .send()
        .await;
    assert_eq!(res.status(), StatusCode::OK);

    // 3. check schema
    let expected_schema = "[[\"logs1\",\"CREATE TABLE IF NOT EXISTS \\\"logs1\\\" (\\n  \\\"id1\\\" INT NULL INVERTED INDEX,\\n  \\\"id2\\\" INT NULL INVERTED INDEX,\\n  \\\"logger\\\" STRING NULL,\\n  \\\"type\\\" STRING NULL SKIPPING INDEX WITH(false_positive_rate = '0.01', granularity = '10240', type = 'BLOOM'),\\n  \\\"log\\\" STRING NULL FULLTEXT INDEX WITH(analyzer = 'English', backend = 'bloom', case_sensitive = 'false', false_positive_rate = '0.01', granularity = '10240'),\\n  \\\"time\\\" TIMESTAMP(9) NOT NULL,\\n  TIME INDEX (\\\"time\\\"),\\n  PRIMARY KEY (\\\"type\\\", \\\"log\\\")\\n)\\n\\nENGINE=mito\\nWITH(\\n  \'comment\' = 'Created on insertion',\\n  append_mode = 'true'\\n)\"]]";
    validate_data(
        "pipeline_schema",
        &client,
        "show create table logs1",
        expected_schema,
    )
    .await;

    // 4. cross-ref pipeline
    // create database test_db
    let res = client
        .post("/v1/sql?sql=create database test_db")
        .header("Content-Type", "application/x-www-form-urlencoded")
        .send()
        .await;
    assert_eq!(res.status(), StatusCode::OK);

    // check test_db created
    validate_data(
        "pipeline_db_schema",
        &client,
        "show databases",
        "[[\"greptime_private\"],[\"information_schema\"],[\"public\"],[\"test_db\"]]",
    )
    .await;

    // cross ref using public's pipeline
    let res = client
        .post("/v1/ingest?db=test_db&table=logs1&pipeline_name=test")
        .header("Content-Type", "application/json")
        .body(data_body)
        .send()
        .await;
    assert_eq!(res.status(), StatusCode::OK);

    // check write success
    validate_data(
        "pipeline_db_schema",
        &client,
        "select * from test_db.logs1",
        "[[2436,2528,\"INTERACT.MANAGER\",\"I\",\"ClusterAdapter:enter sendTextDataToCluster\\\\n\",1716668197217000000]]",
    )
    .await;

    // The inverted, skipping and fulltext index files are only written on flush,
    // so the queries below are the first thing that reads them back.
    flush_table(&client, "test_db.logs1").await;
    validate_data(
        "pipeline_db_inverted_index",
        &client,
        "select id2 from test_db.logs1 where id1 = 2436",
        "[[2528]]",
    )
    .await;
    validate_data(
        "pipeline_db_skipping_index",
        &client,
        "select id1 from test_db.logs1 where type = 'I'",
        "[[2436]]",
    )
    .await;
    validate_data(
        "pipeline_db_fulltext_index",
        &client,
        "select id1 from test_db.logs1 where matches(log, 'ClusterAdapter')",
        "[[2436]]",
    )
    .await;

    // 5. remove pipeline
    let encoded_ver_str: String =
        url::form_urlencoded::byte_serialize(version_str.as_bytes()).collect();
    let res = client
        .delete(format!("/v1/pipelines/test?version={}", encoded_ver_str).as_str())
        .send()
        .await;

    assert_eq!(res.status(), StatusCode::OK);

    // {"pipelines":[{"name":"test","version":"2024-07-04 08:55:29.038347"}],"execution_time_ms":22}
    let content = res.text().await;
    let content: Value = serde_json::from_str(&content).unwrap();
    assert!(content.get("execution_time_ms").unwrap().is_number());

    assert_eq!(
        content.get("pipelines").unwrap().to_string(),
        format!(r#"[{{"name":"test","version":"{}"}}]"#, version_str).as_str()
    );

    // 6. write data failed
    let res = client
        .post("/v1/ingest?db=public&table=logs1&pipeline_name=test")
        .header("Content-Type", "application/json")
        .body(data_body)
        .send()
        .await;
    // todo(shuiyisong): refactor http error handling
    assert_ne!(res.status(), StatusCode::OK);

    guard.remove_all().await;
}

pub async fn test_pipeline_name_in_header(store_type: StorageType) {
    common_telemetry::init_default_ut_logging();
    let (app, mut guard) =
        setup_test_http_app_with_frontend(store_type, "test_pipeline_name_in_header").await;

    let client = TestClient::new(app).await;

    let pipeline_body = r#"
processors:
  - date:
      field: time
      formats:
        - "%Y-%m-%d %H:%M:%S%.3f"
      ignore_missing: true
transform:
  - field: message
    type: string
  - field: time
    type: time
    index: timestamp
"#;

    // create pipeline named `test`
    let res = client
        .post("/v1/events/pipelines/test")
        .header("Content-Type", "application/x-yaml")
        .body(pipeline_body)
        .send()
        .await;
    assert_eq!(res.status(), StatusCode::OK);

    let data_body = r#"
[
  {
    "time": "2024-05-25 20:16:37.217",
    "message": "hello header"
  }
]
"#;

    // 1. pipeline name provided via the `x-greptime-pipeline-name` header,
    //    without the `pipeline_name` query parameter.
    let res = client
        .post("/v1/events/logs?db=public&table=logs1")
        .header("Content-Type", "application/json")
        .header("x-greptime-pipeline-name", "test")
        .body(data_body)
        .send()
        .await;
    assert_eq!(res.status(), StatusCode::OK);
    validate_data(
        "pipeline_name_header",
        &client,
        "select message from logs1",
        "[[\"hello header\"]]",
    )
    .await;

    // 2. the deprecated `x-greptime-log-pipeline-name` header is also accepted.
    let res = client
        .post("/v1/events/logs?db=public&table=logs2")
        .header("Content-Type", "application/json")
        .header("x-greptime-log-pipeline-name", "test")
        .body(data_body)
        .send()
        .await;
    assert_eq!(res.status(), StatusCode::OK);
    validate_data(
        "pipeline_name_log_header",
        &client,
        "select message from logs2",
        "[[\"hello header\"]]",
    )
    .await;

    // 3. the header takes precedence over the query parameter. A bogus
    //    `pipeline_name` query param is overridden by the valid header.
    let res = client
        .post("/v1/events/logs?db=public&table=logs3&pipeline_name=does_not_exist")
        .header("Content-Type", "application/json")
        .header("x-greptime-pipeline-name", "test")
        .body(data_body)
        .send()
        .await;
    assert_eq!(res.status(), StatusCode::OK);
    validate_data(
        "pipeline_name_header_priority",
        &client,
        "select message from logs3",
        "[[\"hello header\"]]",
    )
    .await;

    // 4. when both headers are present, the non-deprecated
    //    `x-greptime-pipeline-name` wins over the deprecated
    //    `x-greptime-log-pipeline-name`.
    let res = client
        .post("/v1/events/logs?db=public&table=logs4")
        .header("Content-Type", "application/json")
        .header("x-greptime-pipeline-name", "test")
        .header("x-greptime-log-pipeline-name", "does_not_exist")
        .body(data_body)
        .send()
        .await;
    assert_eq!(res.status(), StatusCode::OK);
    validate_data(
        "pipeline_name_header_non_deprecated_priority",
        &client,
        "select message from logs4",
        "[[\"hello header\"]]",
    )
    .await;

    // 5. missing pipeline name in both header and query param is rejected.
    let res = client
        .post("/v1/events/logs?db=public&table=logs5")
        .header("Content-Type", "application/json")
        .body(data_body)
        .send()
        .await;
    assert_eq!(res.status(), StatusCode::BAD_REQUEST);

    guard.remove_all().await;
}

#[apply(both_deployment_cases)]
async fn test_json_logs_skip_wal(distributed: bool) {
    let cases = vec![
        HttpWalCase::new(
            "JSON logs",
            "/v1/ingest?table=wal_logs&pipeline_name=greptime_identity",
            "application/json",
            r#"[{"message":"wal test"}]"#,
        ),
        HttpWalCase::new(
            "Events logs",
            "/v1/events/logs?table=wal_events&pipeline_name=greptime_identity",
            "application/json",
            r#"[{"message":"wal test"}]"#,
        ),
    ];
    check_http_skip_wal("json_logs", &cases, distributed).await;
}

pub async fn test_identity_pipeline(store_type: StorageType) {
    common_telemetry::init_default_ut_logging();
    let (app, mut guard) =
        setup_test_http_app_with_frontend(store_type, "test_identity_pipeline").await;

    // handshake
    let client = TestClient::new(app).await;
    let body = r#"{"__time__":1453809242,"__topic__":"","__source__":"10.170.***.***","ip":"10.200.**.***","time":"26/Jan/2016:19:54:02 +0800","url":"POST/PutData?Category=YunOsAccountOpLog&AccessKeyId=<yourAccessKeyId>&Date=Fri%2C%2028%20Jun%202013%2006%3A53%3A30%20GMT&Topic=raw&Signature=<yourSignature>HTTP/1.1","status":"200","user-agent":"aliyun-sdk-java", "json_object": {"a":1,"b":2}, "json_array":[1,2,3]}
{"__time__":1453809242,"__topic__":"","__source__":"10.170.***.***","ip":"10.200.**.***","time":"26/Jan/2016:19:54:02 +0800","url":"POST/PutData?Category=YunOsAccountOpLog&AccessKeyId=<yourAccessKeyId>&Date=Fri%2C%2028%20Jun%202013%2006%3A53%3A30%20GMT&Topic=raw&Signature=<yourSignature>HTTP/1.1","status":"200","user-agent":"aliyun-sdk-java","hasagei":"hasagei","dongdongdong":"guaguagua", "json_object": {"a":1,"b":2}, "json_array":[1,2,3]}"#;
    let res = client
        .post("/v1/ingest?db=public&table=logs&pipeline_name=greptime_identity")
        .header("Content-Type", "application/json")
        .body(body)
        .send()
        .await;

    assert_eq!(res.status(), StatusCode::OK);

    let body: serde_json::Value = res.json().await;

    assert!(body.get("execution_time_ms").unwrap().is_number());
    assert_eq!(body["output"][0]["affectedrows"], 2);

    let res = client.get("/v1/sql?sql=select * from logs").send().await;

    assert_eq!(res.status(), StatusCode::OK);

    let line1_expected = r#"[null,"10.170.***.***",1453809242,"","10.200.**.***","[1,2,3]",1,2,"200","26/Jan/2016:19:54:02 +0800","POST/PutData?Category=YunOsAccountOpLog&AccessKeyId=<yourAccessKeyId>&Date=Fri%2C%2028%20Jun%202013%2006%3A53%3A30%20GMT&Topic=raw&Signature=<yourSignature>HTTP/1.1","aliyun-sdk-java",null,null]"#;
    let line2_expected = r#"[null,"10.170.***.***",1453809242,"","10.200.**.***","[1,2,3]",1,2,"200","26/Jan/2016:19:54:02 +0800","POST/PutData?Category=YunOsAccountOpLog&AccessKeyId=<yourAccessKeyId>&Date=Fri%2C%2028%20Jun%202013%2006%3A53%3A30%20GMT&Topic=raw&Signature=<yourSignature>HTTP/1.1","aliyun-sdk-java","guaguagua","hasagei"]"#;
    let res = client.get("/v1/sql?sql=select * from logs").send().await;
    assert_eq!(res.status(), StatusCode::OK);
    let resp: serde_json::Value = res.json().await;
    let result = resp["output"][0]["records"]["rows"].as_array().unwrap();
    assert_eq!(result.len(), 2);
    let mut line1 = result[0].as_array().unwrap().clone();
    let mut line2 = result[1].as_array().unwrap().clone();
    assert!(line1.first().unwrap().is_i64());
    assert!(line2.first().unwrap().is_i64());
    // set time index to null for assertion
    *line1.first_mut().unwrap() = serde_json::Value::Null;
    *line2.first_mut().unwrap() = serde_json::Value::Null;

    assert_eq!(
        line1,
        serde_json::from_str::<Vec<Value>>(line1_expected).unwrap()
    );
    assert_eq!(
        line2,
        serde_json::from_str::<Vec<Value>>(line2_expected).unwrap()
    );

    let expected = r#"[["greptime_timestamp","TimestampNanosecond","PRI","NO","","TIMESTAMP"],["__source__","String","","YES","","FIELD"],["__time__","Int64","","YES","","FIELD"],["__topic__","String","","YES","","FIELD"],["ip","String","","YES","","FIELD"],["json_array","String","","YES","","FIELD"],["json_object.a","Int64","","YES","","FIELD"],["json_object.b","Int64","","YES","","FIELD"],["status","String","","YES","","FIELD"],["time","String","","YES","","FIELD"],["url","String","","YES","","FIELD"],["user-agent","String","","YES","","FIELD"],["dongdongdong","String","","YES","","FIELD"],["hasagei","String","","YES","","FIELD"]]"#;
    validate_data("identity_schema", &client, "desc logs", expected).await;

    guard.remove_all().await;
}

/// Test for identity pipeline with null values for new columns.
/// This test verifies that null values for columns not yet in the schema
/// are handled correctly - they should NOT push to the row without updating schema.
/// Regression test for: https://github.com/GreptimeTeam/greptimedb/issues/7654
///
/// The bug was that when a null value appeared for a column not in schema:
/// 1. The schema was not updated (correct)
/// 2. But row.push() was still called (BUG!)
///
/// This caused row.len() > schema.len(), leading to integer underflow in the
/// padding loop: `let diff = column_count - row.values.len()` where column_count < row.values.len()
/// causes usize underflow, making the loop try to push billions of elements → OOM.
///
/// To trigger this bug:
/// - Row 1 must have ONLY null values for NEW columns (pushes to row without schema update)
/// - Row 2 must have FEWER new non-null columns than Row 1's null columns
///
/// Example that triggers the bug:
/// - Row 1: {"a": null, "b": null} → row has [ts, null, null] (3 elements), schema has [ts] (1 col)
/// - Row 2: {"c": "value"} → row has [ts, "value"] (2 elements), schema has [ts, c] (2 cols)
/// - Padding: column_count=2, Row1.len()=3 → diff = 2-3 = underflow!
///
/// This test also covers resolve_value function branches:
/// - VrlValue::Null (null values)
/// - VrlValue::Integer (integer values)
/// - VrlValue::Float (floating point values)
/// - VrlValue::Boolean (boolean values)
/// - VrlValue::Bytes (string values)
///
/// Note: VrlValue::Array and VrlValue::Object branches are NOT covered because
/// the identity pipeline flattens nested objects and stringifies arrays before
/// resolve_value is called. Testing those branches would require a custom pipeline.
pub async fn test_identity_pipeline_with_null_column(store_type: StorageType) {
    common_telemetry::init_default_ut_logging();
    let (app, mut guard) =
        setup_test_http_app_with_frontend(store_type, "test_identity_pipeline_with_null_column")
            .await;

    let client = TestClient::new(app).await;

    // Row 1 has 2 null values for new columns (a, b) - these push to row but don't add to schema
    // Row 2 has 1 non-null value for new column (c) - this adds to schema
    // Result: Row 1 has 3 elements [ts, null, null], schema has 2 columns [ts, c]
    // The padding loop: diff = 2 - 3 = usize underflow → OOM
    let body = r#"{"a":null,"b":null}
{"c":"value"}"#;

    let res = client
        .post("/v1/ingest?db=public&table=null_test&pipeline_name=greptime_identity")
        .header("Content-Type", "application/json")
        .body(body)
        .send()
        .await;

    // The buggy code would OOM or panic here due to the integer underflow causing
    // billions of push operations. If we get here, the bug is fixed.
    assert_eq!(res.status(), StatusCode::OK);

    let body: serde_json::Value = res.json().await;
    assert_eq!(body["output"][0]["affectedrows"], 2);

    // Verify the schema only contains columns that had non-null values
    // a and b should NOT be in the schema since they only had null values
    let expected = r#"[["greptime_timestamp","TimestampNanosecond","PRI","NO","","TIMESTAMP"],["c","String","","YES","","FIELD"]]"#;
    validate_data(
        "test_identity_pipeline_null_column_schema",
        &client,
        "desc null_test",
        expected,
    )
    .await;

    // Verify the data is correct
    let res = client
        .get(
            "/v1/sql?sql=select c from null_test order by case when c is null then 0 else 1 end, c",
        )
        .send()
        .await;
    assert_eq!(res.status(), StatusCode::OK);
    let resp: serde_json::Value = res.json().await;
    let rows = resp["output"][0]["records"]["rows"].as_array().unwrap();
    assert_eq!(rows.len(), 2);

    // Row 1 has null for c (column didn't exist when row 1 was processed)
    assert!(rows[0][0].is_null());

    // Row 2 has "value" for c
    assert_eq!(rows[1][0], "value");

    // Test resolve_value function with various data types
    // Covers: VrlValue::Null, Integer, Float, Boolean, Bytes (string)
    // Note: Array and Object are flattened/stringified by identity pipeline before resolve_value
    let body_all_types = r#"{"null_col":null,"int_col":42,"float_col":3.10,"bool_col":true,"str_col":"hello","array_col":[1,2,3],"obj_col":{"nested":"value"}}"#;

    let res = client
        .post("/v1/ingest?db=public&table=all_types_test&pipeline_name=greptime_identity")
        .header("Content-Type", "application/json")
        .body(body_all_types)
        .send()
        .await;
    assert_eq!(res.status(), StatusCode::OK);

    let body: serde_json::Value = res.json().await;
    assert_eq!(body["output"][0]["affectedrows"], 1);

    // Verify the schema contains all non-null column types
    // null_col should NOT be in schema since it only has null value
    // Note: arrays are converted to strings, nested objects are flattened (obj_col.nested)
    let expected = r#"[["greptime_timestamp","TimestampNanosecond","PRI","NO","","TIMESTAMP"],["array_col","String","","YES","","FIELD"],["bool_col","Boolean","","YES","","FIELD"],["float_col","Float64","","YES","","FIELD"],["int_col","Int64","","YES","","FIELD"],["obj_col.nested","String","","YES","","FIELD"],["str_col","String","","YES","","FIELD"]]"#;
    validate_data(
        "test_identity_pipeline_all_types_schema",
        &client,
        "desc all_types_test",
        expected,
    )
    .await;

    // Verify the data values are correct
    let res = client
        .get("/v1/sql?sql=select int_col, float_col, bool_col, str_col from all_types_test")
        .send()
        .await;
    assert_eq!(res.status(), StatusCode::OK);
    let resp: serde_json::Value = res.json().await;
    let rows = resp["output"][0]["records"]["rows"].as_array().unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0][0], 42); // int_col
    assert_eq!(rows[0][1], 3.10); // float_col
    assert_eq!(rows[0][2], true); // bool_col
    assert_eq!(rows[0][3], "hello"); // str_col

    // Test with multiple rows containing different combinations of types
    // This ensures the schema evolution works correctly across rows
    let body_multi_rows = r#"{"int_val":100,"str_val":"first"}
{"int_val":200,"float_val":2.5,"bool_val":false}
{"str_val":"third","array_val":[4,5,6],"nested_obj":{"key":"val"}}"#;

    let res = client
        .post("/v1/ingest?db=public&table=multi_types_test&pipeline_name=greptime_identity")
        .header("Content-Type", "application/json")
        .body(body_multi_rows)
        .send()
        .await;
    assert_eq!(res.status(), StatusCode::OK);

    let body: serde_json::Value = res.json().await;
    assert_eq!(body["output"][0]["affectedrows"], 3);

    // Verify all columns from all rows are in the schema
    // Note: arrays are converted to strings, nested objects are flattened (nested_obj.key)
    // Columns appear in order they were first encountered: Row1(int_val,str_val), Row2(float_val,bool_val), Row3(array_val,nested_obj.key)
    let expected = r#"[["greptime_timestamp","TimestampNanosecond","PRI","NO","","TIMESTAMP"],["int_val","Int64","","YES","","FIELD"],["str_val","String","","YES","","FIELD"],["bool_val","Boolean","","YES","","FIELD"],["float_val","Float64","","YES","","FIELD"],["array_val","String","","YES","","FIELD"],["nested_obj.key","String","","YES","","FIELD"]]"#;
    validate_data(
        "test_identity_pipeline_multi_types_schema",
        &client,
        "desc multi_types_test",
        expected,
    )
    .await;

    // Verify data with nulls for columns not present in each row
    // ORDER BY with explicit NULLS LAST
    let res = client
        .get("/v1/sql?sql=select int_val, str_val, float_val, bool_val from multi_types_test order by case when int_val is null then 1 else 0 end, int_val")
        .send()
        .await;
    assert_eq!(res.status(), StatusCode::OK);
    let resp: serde_json::Value = res.json().await;
    let rows = resp["output"][0]["records"]["rows"].as_array().unwrap();
    assert_eq!(rows.len(), 3);

    // Row 1: int_val=100, str_val="first", float_val=null, bool_val=null
    assert_eq!(rows[0][0], 100);
    assert_eq!(rows[0][1], "first");
    assert!(rows[0][2].is_null());
    assert!(rows[0][3].is_null());

    // Row 2: int_val=200, str_val=null, float_val=2.5, bool_val=false
    assert_eq!(rows[1][0], 200);
    assert!(rows[1][1].is_null());
    assert_eq!(rows[1][2], 2.5);
    assert_eq!(rows[1][3], false);

    // Row 3: int_val=null, str_val="third", float_val=null, bool_val=null (nulls sorted last)
    assert!(rows[2][0].is_null());
    assert_eq!(rows[2][1], "third");
    assert!(rows[2][2].is_null());
    assert!(rows[2][3].is_null());

    guard.remove_all().await;
}

pub async fn test_pipeline_skip_error(store_type: StorageType) {
    common_telemetry::init_default_ut_logging();
    let (app, mut guard) =
        setup_test_http_app_with_frontend(store_type, "test_pipeline_skip_error").await;

    // handshake
    let client = TestClient::new(app).await;

    let pipeline_body = r#"
processors:
  - date:
      field: time
      formats:
        - "%Y-%m-%d %H:%M:%S%.3f"
      ignore_missing: true
transform:
  - field: message
    type: string
  - field: time
    type: time
    index: timestamp
"#;

    // 1. create pipeline
    let res = client
        .post("/v1/events/pipelines/test")
        .header("Content-Type", "application/x-yaml")
        .body(pipeline_body)
        .send()
        .await;
    assert_eq!(res.status(), StatusCode::OK);
    // 2. write data
    let data_body = r#"
[
  {
    "time": "2024-05-25 20:16:37.217",
      "message": "good message"
  },
  {
    "time": "2024-05-25",
    "message": "bad message"
  },
  {
    "message": "another bad message"
  }
]
"#;

    // write data without skip error
    let res = client
        .post("/v1/events/logs?db=public&table=logs1&pipeline_name=test")
        .header("Content-Type", "application/json")
        .body(data_body)
        .send()
        .await;
    assert_eq!(res.status(), StatusCode::BAD_REQUEST);

    // 3. check data
    // without skip error, all data should be dropped
    validate_data(
        "pipeline_skip_error",
        &client,
        "show tables",
        "[[\"demo\"],[\"numbers\"]]",
    )
    .await;

    // write data with skip error
    let res = client
        .post("/v1/events/logs?db=public&table=logs1&pipeline_name=test&skip_error=true")
        .header("Content-Type", "application/json")
        .body(data_body)
        .send()
        .await;
    assert_eq!(res.status(), StatusCode::OK);

    // 4. check data
    // with skip error, only the first row should be written
    validate_data(
        "pipeline_skip_error",
        &client,
        "select message, time from logs1",
        "[[\"good message\",1716668197217000000]]",
    )
    .await;

    // write data with skip error on header
    // header has a higher priority than params
    // write one row
    let res = client
        .post("/v1/events/logs?db=public&table=logs1&pipeline_name=test&skip_error=false")
        .header("Content-Type", "application/json")
        .header("x-greptime-pipeline-params", "skip_error=true")
        .body(data_body)
        .send()
        .await;

    assert_eq!(res.status(), StatusCode::OK);

    // write one row
    let res = client
        .post("/v1/events/logs?db=public&table=logs1&pipeline_name=test&skip_error=true")
        .header("Content-Type", "application/json")
        .body(data_body)
        .send()
        .await;

    assert_eq!(res.status(), StatusCode::OK);

    // write zero row
    let res = client
        .post("/v1/events/logs?db=public&table=logs1&pipeline_name=test&skip_error=true")
        .header("Content-Type", "application/json")
        .header("x-greptime-pipeline-params", "skip_error=false")
        .body(data_body)
        .send()
        .await;
    assert_eq!(res.status(), StatusCode::BAD_REQUEST);

    // 5. check data
    // it will be three rows with the same ts
    validate_data(
        "pipeline_skip_error",
        &client,
        "select message, time from logs1",
        "[[\"good message\",1716668197217000000],[\"good message\",1716668197217000000],[\"good message\",1716668197217000000]]",
    )
    .await;

    guard.remove_all().await;
}

pub async fn test_pipeline_filter(store_type: StorageType) {
    common_telemetry::init_default_ut_logging();
    let (app, mut guard) =
        setup_test_http_app_with_frontend(store_type, "test_pipeline_filter").await;

    // handshake
    let client = TestClient::new(app).await;

    let pipeline_body = r#"
processors:
  - date:
      field: time
      formats:
        - "%Y-%m-%d %H:%M:%S%.3f"
  - filter:
      field: name
      targets:
        - John
transform:
  - field: name
    type: string
  - field: time
    type: time
    index: timestamp
"#;

    // 1. create pipeline
    let res = client
        .post("/v1/events/pipelines/test")
        .header("Content-Type", "application/x-yaml")
        .body(pipeline_body)
        .send()
        .await;
    assert_eq!(res.status(), StatusCode::OK);

    // 2. write data
    let data_body = r#"
[
  {
    "time": "2024-05-25 20:16:37.217",
    "name": "John"
  },
  {
    "time": "2024-05-25 20:16:37.218",
    "name": "JoHN"
  },
  {
    "time": "2024-05-25 20:16:37.328",
    "name": "Jane"
  }
]
"#;

    let res = client
        .post("/v1/events/logs?db=public&table=logs1&pipeline_name=test")
        .header("Content-Type", "application/json")
        .body(data_body)
        .send()
        .await;
    assert_eq!(res.status(), StatusCode::OK);

    validate_data(
        "pipeline_filter",
        &client,
        "select * from logs1",
        "[[\"Jane\",1716668197328000000]]",
    )
    .await;

    guard.remove_all().await;
}

pub async fn test_pipeline_create_table(store_type: StorageType) {
    common_telemetry::init_default_ut_logging();
    let (app, mut guard) =
        setup_test_http_app_with_frontend(store_type, "test_pipeline_create_table").await;

    // handshake
    let client = TestClient::new(app).await;

    let pipeline_body = r#"
processors:
- dissect:
    fields:
      - message
    patterns:
      - '%{ip_address} - %{username} [%{timestamp}] "%{http_method} %{request_line} %{protocol}" %{status_code} %{response_size}'
    ignore_missing: true
- date:
    fields:
      - timestamp
    formats:
      - "%d/%b/%Y:%H:%M:%S %z"

transform:
  - fields:
      - timestamp
    type: time
    index: timestamp
  - fields:
      - ip_address
    type: string
    index: skipping
  - fields:
      - username
    type: string
    tag: true
  - fields:
      - http_method
    type: string
    index: inverted
  - fields:
      - request_line
    type: string
    index: fulltext
  - fields:
      - protocol
    type: string
  - fields:
      - status_code
    type: int32
    index: inverted
    tag: true
  - fields:
      - response_size
    type: int64
    on_failure: default
    default: 0
  - fields:
      - message
    type: string
"#;

    // 1. create pipeline
    let res = client
        .post("/v1/events/pipelines/test")
        .header("Content-Type", "application/x-yaml")
        .body(pipeline_body)
        .send()
        .await;
    assert_eq!(res.status(), StatusCode::OK);

    let res = client
        .get("/v1/pipelines/test/ddl?table=logs1")
        .send()
        .await;
    assert_eq!(res.status(), StatusCode::OK);
    let resp: serde_json::Value = res.json().await;
    let sql = resp
        .get("sql")
        .unwrap()
        .get("sql")
        .unwrap()
        .as_str()
        .unwrap();

    assert_eq!(
        "CREATE TABLE IF NOT EXISTS `logs1` (\n  `timestamp` TIMESTAMP(9) NOT NULL,\n  `ip_address` STRING NULL SKIPPING INDEX WITH(false_positive_rate = '0.01', granularity = '10240', type = 'BLOOM'),\n  `username` STRING NULL,\n  `http_method` STRING NULL INVERTED INDEX,\n  `request_line` STRING NULL FULLTEXT INDEX WITH(analyzer = 'English', backend = 'bloom', case_sensitive = 'false', false_positive_rate = '0.01', granularity = '10240'),\n  `protocol` STRING NULL,\n  `status_code` INT NULL INVERTED INDEX,\n  `response_size` BIGINT NULL,\n  `message` STRING NULL,\n  TIME INDEX (`timestamp`),\n  PRIMARY KEY (`username`, `status_code`)\n)\nENGINE=mito\nWITH(\n  append_mode = 'true'\n)",
        sql
    );

    guard.remove_all().await;
}

pub async fn test_pipeline_index_options(store_type: StorageType) {
    common_telemetry::init_default_ut_logging();
    let (app, mut guard) =
        setup_test_http_app_with_frontend(store_type, "test_pipeline_index_options").await;

    let client = TestClient::new(app).await;

    let pipeline_body = r#"
processors:
  - date:
      field: ts
      formats:
        - "%Y-%m-%d %H:%M:%S%.3f"
      ignore_missing: true

transform:
  - field: message
    type: string
    index:
      type: fulltext
      options:
        analyzer: Chinese
        case_sensitive: true
        backend: bloom
        granularity: 2048
        false_positive_rate: 0.02
  - field: trace_id
    type: int64
    index:
      type: skipping
      options:
        granularity: 1024
        false_positive_rate: 0.05
        type: BLOOM
  - field: ts
    type: time
    index: timestamp
"#;

    let res = client
        .post("/v1/pipelines/index_options")
        .header("Content-Type", "application/x-yaml")
        .body(pipeline_body)
        .send()
        .await;
    assert_eq!(res.status(), StatusCode::OK);

    let data_body = r#"
[
  {
    "message": "hello greptime",
    "trace_id": 42,
    "ts": "2024-05-25 20:16:37.217"
  }
]
"#;
    let res = client
        .post("/v1/ingest?db=public&table=pipeline_index_options&pipeline_name=index_options")
        .header("Content-Type", "application/json")
        .body(data_body)
        .send()
        .await;
    assert_eq!(res.status(), StatusCode::OK);

    let expected_schema = "[[\"pipeline_index_options\",\"CREATE TABLE IF NOT EXISTS \\\"pipeline_index_options\\\" (\\n  \\\"message\\\" STRING NULL FULLTEXT INDEX WITH(analyzer = 'Chinese', backend = 'bloom', case_sensitive = 'true', false_positive_rate = '0.02', granularity = '2048'),\\n  \\\"trace_id\\\" BIGINT NULL SKIPPING INDEX WITH(false_positive_rate = '0.05', granularity = '1024', type = 'BLOOM'),\\n  \\\"ts\\\" TIMESTAMP(9) NOT NULL,\\n  TIME INDEX (\\\"ts\\\")\\n)\\n\\nENGINE=mito\\nWITH(\\n  'comment' = 'Created on insertion',\\n  append_mode = 'true'\\n)\"]]";
    validate_data(
        "pipeline_index_options_schema",
        &client,
        "show create table pipeline_index_options",
        expected_schema,
    )
    .await;

    // The fulltext and skipping index files are only written on flush, so the
    // queries below are the first thing that reads them back.
    flush_table(&client, "pipeline_index_options").await;
    validate_data(
        "pipeline_index_options_fulltext",
        &client,
        "select trace_id from pipeline_index_options where matches(message, 'greptime')",
        "[[42]]",
    )
    .await;
    validate_data(
        "pipeline_index_options_skipping",
        &client,
        "select message from pipeline_index_options where trace_id = 42",
        r#"[["hello greptime"]]"#,
    )
    .await;

    guard.remove_all().await;
}

pub async fn test_pipeline_dispatcher(storage_type: StorageType) {
    common_telemetry::init_default_ut_logging();
    let (app, mut guard) =
        setup_test_http_app_with_frontend(storage_type, "test_pipeline_dispatcher").await;

    // handshake
    let client = TestClient::new(app).await;

    let root_pipeline = r#"
processors:
  - date:
      field: time
      formats:
        - "%Y-%m-%d %H:%M:%S%.3f"
      ignore_missing: true

dispatcher:
  field: type
  rules:
    - value: http
      table_suffix: _http
      pipeline: http
    - value: db
      table_suffix: _db
    - value: not_found
      table_suffix: _not_found
      pipeline: not_found

transform:
  - fields:
      - id1, id1_root
      - id2, id2_root
    type: int32
  - fields:
      - type
      - log
      - logger
    type: string
  - field: time
    type: time
    index: timestamp
"#;

    let http_pipeline = r#"
processors:

transform:
  - fields:
      - id1, id1_http
      - id2, id2_http
    type: int32
  - fields:
      - log
      - logger
    type: string
  - field: time
    type: time
    index: timestamp
"#;

    // 1. create pipeline
    let res = client
        .post("/v1/events/pipelines/root")
        .header("Content-Type", "application/x-yaml")
        .body(root_pipeline)
        .send()
        .await;

    assert_eq!(res.status(), StatusCode::OK);

    let res = client
        .post("/v1/events/pipelines/http")
        .header("Content-Type", "application/x-yaml")
        .body(http_pipeline)
        .send()
        .await;

    assert_eq!(res.status(), StatusCode::OK);

    // 2. write data
    let data_body = r#"
[
  {
    "id1": "2436",
    "id2": "2528",
    "logger": "INTERACT.MANAGER",
    "type": "http",
    "time": "2024-05-25 20:16:37.217",
    "log": "ClusterAdapter:enter sendTextDataToCluster\\n"
  }
]
"#;
    let res = client
        .post("/v1/events/logs?db=public&table=logs1&pipeline_name=root")
        .header("Content-Type", "application/json")
        .body(data_body)
        .send()
        .await;
    assert_eq!(res.status(), StatusCode::OK);

    let data_body = r#"
[
  {
    "id1": "2436",
    "id2": "2528",
    "logger": "INTERACT.MANAGER",
    "type": "db",
    "time": "2024-05-25 20:16:37.217",
    "log": "ClusterAdapter:enter sendTextDataToCluster\\n"
  }
]
"#;
    let res = client
        .post("/v1/events/logs?db=public&table=logs1&pipeline_name=root")
        .header("Content-Type", "application/json")
        .body(data_body)
        .send()
        .await;
    assert_eq!(res.status(), StatusCode::OK);

    let data_body = r#"
[
  {
    "id1": "2436",
    "id2": "2528",
    "logger": "INTERACT.MANAGER",
    "type": "api",
    "time": "2024-05-25 20:16:37.217",
    "log": "ClusterAdapter:enter sendTextDataToCluster\\n"
  }
]
"#;
    let res = client
        .post("/v1/events/logs?db=public&table=logs1&pipeline_name=root")
        .header("Content-Type", "application/json")
        .body(data_body)
        .send()
        .await;
    assert_eq!(res.status(), StatusCode::OK);

    let data_body = r#"
[
  {
    "id1": "2436",
    "id2": "2528",
    "logger": "INTERACT.MANAGER",
    "type": "not_found",
    "time": "2024-05-25 20:16:37.217",
    "log": "ClusterAdapter:enter sendTextDataToCluster\\n"
  }
]
"#;
    let res = client
        .post("/v1/events/logs?db=public&table=logs1&pipeline_name=root")
        .header("Content-Type", "application/json")
        .body(data_body)
        .send()
        .await;
    assert_eq!(res.status(), StatusCode::BAD_REQUEST);

    // 3. verify data
    let expected = "[[2436]]";
    validate_data(
        "test_dispatcher_pipeline default table",
        &client,
        "select id1_root from logs1",
        expected,
    )
    .await;

    let expected = "[[2436]]";
    validate_data(
        "test_dispatcher_pipeline http table",
        &client,
        "select id1_http from logs1_http",
        expected,
    )
    .await;

    let expected = "[[\"2436\"]]";
    validate_data(
        "test_dispatcher_pipeline db table",
        &client,
        "select id1 from logs1_db",
        expected,
    )
    .await;

    guard.remove_all().await;
}

pub async fn test_pipeline_suffix_template(storage_type: StorageType) {
    common_telemetry::init_default_ut_logging();
    let (app, mut guard) =
        setup_test_http_app_with_frontend(storage_type, "test_pipeline_suffix_template").await;

    // handshake
    let client = TestClient::new(app).await;

    let root_pipeline = r#"
processors:
  - date:
      field: time
      formats:
        - "%Y-%m-%d %H:%M:%S%.3f"
      ignore_missing: true

transform:
  - fields:
      - id1, id1_root
      - id2, id2_root
    type: int32
  - fields:
      - type
      - log
      - logger
    type: string
  - field: time
    type: time
    index: timestamp
table_suffix: _${type}
"#;

    // 1. create pipeline
    let res = client
        .post("/v1/events/pipelines/root")
        .header("Content-Type", "application/x-yaml")
        .body(root_pipeline)
        .send()
        .await;

    assert_eq!(res.status(), StatusCode::OK);

    // 2. write data
    let data_body = r#"
[
  {
    "id1": "2436",
    "id2": "2528",
    "logger": "INTERACT.MANAGER",
    "type": "http",
    "time": "2024-05-25 20:16:37.217",
    "log": "ClusterAdapter:enter sendTextDataToCluster\\n"
  },
  {
    "id1": "2436",
    "id2": "2528",
    "logger": "INTERACT.MANAGER",
    "type": "http",
    "time": "2024-05-25 20:16:37.217",
    "log": "ClusterAdapter:enter sendTextDataToCluster\\n"
  },
  {
    "id1": "2436",
    "id2": "2528",
    "logger": "INTERACT.MANAGER",
    "type": "db",
    "time": "2024-05-25 20:16:37.217",
    "log": "ClusterAdapter:enter sendTextDataToCluster\\n"
  },
  {
    "id1": "2436",
    "id2": "2528",
    "logger": "INTERACT.MANAGER",
    "type": "http",
    "time": "2024-05-25 20:16:37.217",
    "log": "ClusterAdapter:enter sendTextDataToCluster\\n"
  },
  {
    "id1": "2436",
    "id2": "2528",
    "logger": "INTERACT.MANAGER",
    "time": "2024-05-25 20:16:37.217",
    "log": "ClusterAdapter:enter sendTextDataToCluster\\n"
  }
]
"#;
    let res = client
        .post("/v1/events/logs?db=public&table=d_table&pipeline_name=root")
        .header("Content-Type", "application/json")
        .body(data_body)
        .send()
        .await;
    assert_eq!(res.status(), StatusCode::OK);

    // 3. check table list
    validate_data(
        "test_pipeline_suffix_template_table_list",
        &client,
        "show tables",
        "[[\"d_table\"],[\"d_table_db\"],[\"d_table_http\"],[\"demo\"],[\"numbers\"]]",
    )
    .await;

    // 4. check each table's data
    validate_data(
        "test_pipeline_suffix_template_default",
        &client,
        "select * from d_table",
        "[[2436,2528,null,\"ClusterAdapter:enter sendTextDataToCluster\\\\n\",\"INTERACT.MANAGER\",1716668197217000000]]",
    )
    .await;

    validate_data(
        "test_pipeline_name_template_db",
        &client,
        "select * from d_table_db",
        "[[2436,2528,\"db\",\"ClusterAdapter:enter sendTextDataToCluster\\\\n\",\"INTERACT.MANAGER\",1716668197217000000]]",
    )
    .await;

    validate_data(
        "test_pipeline_name_template_http",
        &client,
        "select * from d_table_http",
        "[[2436,2528,\"http\",\"ClusterAdapter:enter sendTextDataToCluster\\\\n\",\"INTERACT.MANAGER\",1716668197217000000],[2436,2528,\"http\",\"ClusterAdapter:enter sendTextDataToCluster\\\\n\",\"INTERACT.MANAGER\",1716668197217000000],[2436,2528,\"http\",\"ClusterAdapter:enter sendTextDataToCluster\\\\n\",\"INTERACT.MANAGER\",1716668197217000000]]",
    )
    .await;

    guard.remove_all().await;
}

pub async fn test_pipeline_context(storage_type: StorageType) {
    common_telemetry::init_default_ut_logging();
    let (app, mut guard) =
        setup_test_http_app_with_frontend(storage_type, "test_pipeline_context").await;

    // handshake
    let client = TestClient::new(app).await;

    let root_pipeline = r#"
processors:
  - date:
      field: time
      formats:
        - "%Y-%m-%d %H:%M:%S%.3f"
      ignore_missing: true

transform:
  - fields:
      - id1, id1_root
      - id2, id2_root
    type: int32
  - fields:
      - type
      - log
      - logger
    type: string
  - field: time
    type: time
    index: timestamp
table_suffix: _${type}
"#;

    // 1. create pipeline
    let res = client
        .post("/v1/events/pipelines/root")
        .header("Content-Type", "application/x-yaml")
        .body(root_pipeline)
        .send()
        .await;

    assert_eq!(res.status(), StatusCode::OK);

    // 2. write data
    let data_body = r#"
[
  {
    "id1": "2436",
    "id2": "2528",
    "logger": "INTERACT.MANAGER",
    "type": "http",
    "time": "2024-05-25 20:16:37.217",
    "log": "ClusterAdapter:enter sendTextDataToCluster\\n",
    "greptime_ttl": "1d",
    "greptime_skip_wal": "true"
  },
  {
    "id1": "2436",
    "id2": "2528",
    "logger": "INTERACT.MANAGER",
    "type": "db",
    "time": "2024-05-25 20:16:37.217",
    "log": "ClusterAdapter:enter sendTextDataToCluster\\n"
  }
]
"#;
    let res = client
        .post("/v1/events/logs?db=public&table=d_table&pipeline_name=root")
        .header("Content-Type", "application/json")
        .body(data_body)
        .send()
        .await;
    assert_eq!(res.status(), StatusCode::OK);

    // 3. check table list
    validate_data(
        "test_pipeline_context_table_list",
        &client,
        "show tables",
        "[[\"d_table_db\"],[\"d_table_http\"],[\"demo\"],[\"numbers\"]]",
    )
    .await;

    // 4. check each table's data
    // CREATE TABLE IF NOT EXISTS "d_table_db" (
    //     ... ignore
    //     )
    //   ENGINE=mito
    //   WITH(
    //     'comment' = 'Created on insertion',
    //     append_mode = 'true'
    //     )
    let expected = "[[\"d_table_db\",\"CREATE TABLE IF NOT EXISTS \\\"d_table_db\\\" (\\n  \\\"id1_root\\\" INT NULL,\\n  \\\"id2_root\\\" INT NULL,\\n  \\\"type\\\" STRING NULL,\\n  \\\"log\\\" STRING NULL,\\n  \\\"logger\\\" STRING NULL,\\n  \\\"time\\\" TIMESTAMP(9) NOT NULL,\\n  TIME INDEX (\\\"time\\\")\\n)\\n\\nENGINE=mito\\nWITH(\\n  'comment' = 'Created on insertion',\\n  append_mode = 'true'\\n)\"]]";

    validate_data(
        "test_pipeline_context_db",
        &client,
        "show create table d_table_db",
        expected,
    )
    .await;

    // CREATE TABLE IF NOT EXISTS "d_table_http" (
    //     ... ignore
    //     )
    //     ENGINE=mito
    //   WITH(
    //     'comment' = 'Created on insertion',
    //     append_mode = 'true',
    //     skip_wal = 'true',
    //     ttl = '1day'
    //     )
    let expected = "[[\"d_table_http\",\"CREATE TABLE IF NOT EXISTS \\\"d_table_http\\\" (\\n  \\\"id1_root\\\" INT NULL,\\n  \\\"id2_root\\\" INT NULL,\\n  \\\"type\\\" STRING NULL,\\n  \\\"log\\\" STRING NULL,\\n  \\\"logger\\\" STRING NULL,\\n  \\\"time\\\" TIMESTAMP(9) NOT NULL,\\n  TIME INDEX (\\\"time\\\")\\n)\\n\\nENGINE=mito\\nWITH(\\n  \'comment\' = 'Created on insertion',\\n  append_mode = 'true',\\n  skip_wal = 'true',\\n  ttl = '1day'\\n)\"]]";
    validate_data(
        "test_pipeline_context_http",
        &client,
        "show create table d_table_http",
        expected,
    )
    .await;

    guard.remove_all().await;
}

pub async fn test_pipeline_vrl_host_access(storage_type: StorageType) {
    let pipeline = r#"
processors:
  - vrl:
      source: |
        .value = is_string(get_env_var("GREPTIME_VRL_HOST_ACCESS_TEST") ?? "missing")
        .
transform:
  - field: value
    type: boolean
"#;

    for allow_vrl_host_access in [false, true] {
        let mut instance = tests_integration::standalone::GreptimeDbStandaloneBuilder::new(
            "test_pipeline_vrl_host_access",
        )
        .with_default_store_type(storage_type)
        .with_pipeline_options(pipeline::PipelineOptions {
            // Force named dry-runs to reload and compile the stored definition.
            cache_ttl: Duration::ZERO,
            allow_vrl_host_access,
            ..Default::default()
        })
        .build()
        .await;
        let server = HttpServerBuilder::new(HttpOptions::default())
            .with_log_ingest_handler(instance.fe_instance().clone(), None, None)
            .build();
        let client = TestClient::new(server.build(server.make_app()).unwrap()).await;

        let response = client
            .post("/v1/pipelines/_dryrun")
            .header("Content-Type", "application/json")
            .body(json!({"pipeline": pipeline, "data": "[{}]"}).to_string())
            .send()
            .await;
        let expected_status = if allow_vrl_host_access {
            StatusCode::OK
        } else {
            StatusCode::BAD_REQUEST
        };
        assert_eq!(response.status(), expected_status);
        if !allow_vrl_host_access {
            assert!(response.text().await.contains("undefined function"));
        }

        let response = client
            .post("/v1/pipelines/host_policy")
            .header("Content-Type", "application/x-yaml")
            .body(pipeline)
            .send()
            .await;
        assert_eq!(response.status(), expected_status);

        if allow_vrl_host_access {
            let response = client
                .post("/v1/pipelines/_dryrun")
                .header("Content-Type", "application/json")
                .body(json!({"pipeline_name": "host_policy", "data": "[{}]"}).to_string())
                .send()
                .await;
            assert_eq!(response.status(), StatusCode::OK);
        }
        instance.guard.remove_all().await;
    }
}

pub async fn test_pipeline_ignore_errors_config(storage_type: StorageType) {
    let pipeline = "transform:\n  - field: value\n    type: int32\n";
    let data = "{\"value\":1}\ninvalid JSON\n{\"value\":2}\n";

    for ignore_errors in [false, true] {
        let mut instance = tests_integration::standalone::GreptimeDbStandaloneBuilder::new(
            "test_pipeline_ignore_errors_config",
        )
        .with_default_store_type(storage_type)
        .with_pipeline_options(pipeline::PipelineOptions {
            ignore_errors,
            ..Default::default()
        })
        .build()
        .await;
        let server = HttpServerBuilder::new(HttpOptions::default())
            .with_log_ingest_handler(instance.fe_instance().clone(), None, None)
            .build();
        let client = TestClient::new(server.build(server.make_app()).unwrap()).await;
        let response = client
            .post("/v1/pipelines/ignore_errors")
            .header("Content-Type", "application/x-yaml")
            .body(pipeline)
            .send()
            .await;
        assert_eq!(response.status(), StatusCode::OK);

        for request_override in [None, Some(false), Some(true)] {
            let effective = request_override.unwrap_or(ignore_errors);
            let query = request_override
                .map(|value| format!("&ignore_errors={value}"))
                .unwrap_or_default();
            let expected_status = if effective {
                StatusCode::OK
            } else {
                StatusCode::BAD_REQUEST
            };

            for path in ["/v1/ingest", "/v1/events/logs"] {
                let response = client
                    .post(&format!(
                        "{path}?table=logs&pipeline_name=ignore_errors{query}"
                    ))
                    .header("Content-Type", "application/x-ndjson")
                    .body(data)
                    .send()
                    .await;
                assert_eq!(response.status(), expected_status);
                if effective {
                    let body: Value = response.json().await;
                    assert_eq!(body["output"][0]["affectedrows"], 2);
                }
            }

            for (content_type, body) in [
                ("application/x-ndjson", data.to_string()),
                (
                    "application/json",
                    json!({
                        "pipeline_name": "ignore_errors",
                        "data_type": "application/x-ndjson",
                        "data": data,
                    })
                    .to_string(),
                ),
                (
                    "application/json",
                    json!({
                        "pipeline": pipeline,
                        "data_type": "application/x-ndjson",
                        "data": data,
                    })
                    .to_string(),
                ),
            ] {
                let response = client
                    .post(&format!(
                        "/v1/pipelines/_dryrun?pipeline_name=ignore_errors{query}"
                    ))
                    .header("Content-Type", content_type)
                    .body(body)
                    .send()
                    .await;
                assert_eq!(response.status(), expected_status);
                if effective {
                    let body: Value = response.json().await;
                    assert_eq!(body[0]["rows"].as_array().unwrap().len(), 2);
                }
            }

            let response = client
                .post(&format!(
                    "/v1/ingest?table=timestamps&pipeline_name=greptime_identity\
                     &custom_time_index=ts;epoch;s{query}"
                ))
                .header("Content-Type", "application/json")
                .body(r#"{"ts":"invalid","value":1}"#)
                .send()
                .await;
            assert_eq!(
                response.status(),
                if effective {
                    StatusCode::OK
                } else {
                    StatusCode::BAD_REQUEST
                }
            );
            if effective {
                let body: Value = response.json().await;
                assert_eq!(body["output"][0]["affectedrows"], 1);
            }
        }

        // Parsing tolerance does not enable skipping pipeline execution errors.
        let response = client
            .post("/v1/ingest?table=logs&pipeline_name=ignore_errors&ignore_errors=true")
            .header("Content-Type", "application/json")
            .body(r#"{"value":"not an integer"}"#)
            .send()
            .await;
        assert!(!response.status().is_success());

        instance.guard.remove_all().await;
    }
}

pub async fn test_pipeline_with_vrl(storage_type: StorageType) {
    common_telemetry::init_default_ut_logging();
    let (app, mut guard) =
        setup_test_http_app_with_frontend(storage_type, "test_pipeline_with_vrl").await;

    // handshake
    let client = TestClient::new(app).await;

    let pipeline = r#"
processors:
  - date:
      field: time
      formats:
        - "%Y-%m-%d %H:%M:%S%.3f"
      ignore_missing: true
  - vrl:
      source: |
        .from_source = "channel_2"
        cond, err = .id1 > .id2
        if (cond) {
            .from_source = "channel_1"
        }
        del(.id1)
        del(.id2)
        .

transform:
  - fields:
      - from_source
    type: string
  - field: time
    type: time
    index: timestamp
"#;

    // 1. create pipeline
    let res = client
        .post("/v1/events/pipelines/root")
        .header("Content-Type", "application/x-yaml")
        .body(pipeline)
        .send()
        .await;

    assert_eq!(res.status(), StatusCode::OK);

    // 2. write data
    let data_body = r#"
[
  {
    "id1": 2436,
    "id2": 123,
    "time": "2024-05-25 20:16:37.217"
  }
]
"#;
    let res = client
        .post("/v1/events/logs?db=public&table=d_table&pipeline_name=root")
        .header("Content-Type", "application/json")
        .body(data_body)
        .send()
        .await;
    assert_eq!(res.status(), StatusCode::OK);

    validate_data(
        "test_pipeline_with_vrl",
        &client,
        "select * from d_table",
        "[[\"channel_1\",1716668197217000000]]",
    )
    .await;

    guard.remove_all().await;
}

pub async fn test_pipeline_with_hint_vrl(storage_type: StorageType) {
    common_telemetry::init_default_ut_logging();
    let (app, mut guard) =
        setup_test_http_app_with_frontend(storage_type, "test_pipeline_with_hint_vrl").await;

    // handshake
    let client = TestClient::new(app).await;

    let pipeline = r#"
processors:
  - date:
      field: time
      formats:
        - "%Y-%m-%d %H:%M:%S%.3f"
      ignore_missing: true
  - vrl:
      source: |
        .greptime_table_suffix, err = "_" + .id
        .

transform:
  - fields:
      - id
    type: int32
  - field: time
    type: time
    index: timestamp
"#;

    // 1. create pipeline
    let res = client
        .post("/v1/events/pipelines/root")
        .header("Content-Type", "application/x-yaml")
        .body(pipeline)
        .send()
        .await;

    assert_eq!(res.status(), StatusCode::OK);

    // 2. write data
    let data_body = r#"
[
  {
    "id": "2436",
    "time": "2024-05-25 20:16:37.217"
  }
]
"#;
    let res = client
        .post("/v1/events/logs?db=public&table=d_table&pipeline_name=root")
        .header("Content-Type", "application/json")
        .body(data_body)
        .send()
        .await;
    assert_eq!(res.status(), StatusCode::OK);

    validate_data(
        "test_pipeline_with_hint_vrl",
        &client,
        "show tables",
        "[[\"d_table_2436\"],[\"demo\"],[\"numbers\"]]",
    )
    .await;

    guard.remove_all().await;
}

#[apply(both_deployment_cases)]
async fn test_influxdb_skip_wal(distributed: bool) {
    let cases = vec![
        HttpWalCase::new(
            "InfluxDB v1",
            "/v1/influxdb/write?db=public",
            "text/plain",
            "wal_influx,host=a value=1 1700000000000000000",
        ),
        HttpWalCase::new(
            "InfluxDB v2",
            "/v1/influxdb/api/v2/write?bucket=public",
            "text/plain",
            "wal_influx_v2,host=a value=1 1700000000000000000",
        ),
    ];
    check_http_skip_wal("influxdb", &cases, distributed).await;
}

pub async fn test_influxdb_write_with_hints(storage_type: StorageType) {
    common_telemetry::init_default_ut_logging();
    let (app, mut guard) =
        setup_test_http_app_with_frontend(storage_type, "test_influxdb_write_with_hints").await;

    let client = TestClient::new(app).await;

    let result = client
        .post("/v1/influxdb/write?db=public")
        .header("x-greptime-hints", "sst_format=flat,ttl=30d,skip_wal=true")
        .body("sst_fmt_table,host=host1 cpu=1.2 1664370459457010101")
        .send()
        .await;
    assert_eq!(result.status(), 204);

    let res = client
        .get("/v1/sql?sql=show create table sst_fmt_table")
        .send()
        .await;
    assert_eq!(res.status(), StatusCode::OK);
    let resp = res.text().await;
    assert!(
        resp.contains("sst_format = 'flat'"),
        "expected sst_format = 'flat' in SHOW CREATE TABLE output, got: {resp}"
    );
    assert!(
        resp.contains("ttl = '30days'"),
        "expected ttl = '30days' in SHOW CREATE TABLE output, got: {resp}"
    );
    assert!(
        resp.contains("skip_wal = 'true'"),
        "expected skip_wal = 'true' in SHOW CREATE TABLE output, got: {resp}"
    );

    guard.remove_all().await;
}

pub async fn test_influxdb_write_with_append_mode_hint(storage_type: StorageType) {
    common_telemetry::init_default_ut_logging();
    let (app, mut guard) = setup_test_http_app_with_frontend(
        storage_type,
        "test_influxdb_write_with_append_mode_hint",
    )
    .await;

    let client = TestClient::new(app).await;

    let result = client
        .post("/v1/influxdb/write?db=public")
        .header("x-greptime-hint-append_mode", "true")
        .body("append_mode_table,host=host1 cpu=1.2 1664370459457010101")
        .send()
        .await;
    assert_eq!(result.status(), 204);

    let res = client
        .get("/v1/sql?sql=show create table append_mode_table")
        .send()
        .await;
    assert_eq!(res.status(), StatusCode::OK);
    let resp = res.text().await;
    assert!(
        resp.contains("append_mode = 'true'"),
        "expected append_mode = 'true' in SHOW CREATE TABLE output, got: {resp}"
    );
    assert!(
        resp.contains("merge_mode = 'last_row'"),
        "expected merge_mode = 'last_row' in SHOW CREATE TABLE output, got: {resp}"
    );

    guard.remove_all().await;
}

/// Test one-to-many VRL pipeline expansion.
/// This test verifies that a VRL processor can return an array, which results in
/// multiple output rows from a single input row.
pub async fn test_pipeline_one_to_many_vrl(storage_type: StorageType) {
    common_telemetry::init_default_ut_logging();
    let (app, mut guard) =
        setup_test_http_app_with_frontend(storage_type, "test_pipeline_one_to_many_vrl").await;

    let client = TestClient::new(app).await;

    // Pipeline that expands events array into multiple rows
    let pipeline = r#"
processors:
  - date:
      field: timestamp
      formats:
        - "%Y-%m-%d %H:%M:%S"
      ignore_missing: true
  - vrl:
      source: |
        # Extract events array and expand each event into a separate row
        events = del(.events)
        base_host = del(.host)
        base_timestamp = del(.timestamp)

        # Map each event to a complete row object
        map_values(array!(events)) -> |event| {
            {
                "host": base_host,
                "event_type": event.type,
                "event_value": event.value,
                "timestamp": base_timestamp
            }
        }

transform:
  - field: host
    type: string
  - field: event_type
    type: string
  - field: event_value
    type: int32
  - field: timestamp
    type: time
    index: timestamp
"#;

    // 1. create pipeline
    let res = client
        .post("/v1/events/pipelines/one_to_many")
        .header("Content-Type", "application/x-yaml")
        .body(pipeline)
        .send()
        .await;
    assert_eq!(res.status(), StatusCode::OK);

    // 2. write data - single input with multiple events
    let data_body = r#"
[
  {
    "host": "server1",
    "timestamp": "2024-05-25 20:16:37",
    "events": [
      {"type": "cpu", "value": 80},
      {"type": "memory", "value": 60},
      {"type": "disk", "value": 45}
    ]
  }
]
"#;
    let res = client
        .post("/v1/events/logs?db=public&table=metrics&pipeline_name=one_to_many")
        .header("Content-Type", "application/json")
        .body(data_body)
        .send()
        .await;
    assert_eq!(res.status(), StatusCode::OK);

    // 3. verify: one input row should produce three output rows
    validate_data(
        "test_pipeline_one_to_many_vrl_count",
        &client,
        "select count(*) from metrics",
        "[[3]]",
    )
    .await;

    // 4. verify the actual data
    validate_data(
        "test_pipeline_one_to_many_vrl_data",
        &client,
        "select host, event_type, event_value from metrics order by event_type",
        "[[\"server1\",\"cpu\",80],[\"server1\",\"disk\",45],[\"server1\",\"memory\",60]]",
    )
    .await;

    // 5. Test with multiple input rows, each producing multiple output rows
    let data_body2 = r#"
[
  {
    "host": "server2",
    "timestamp": "2024-05-25 20:17:00",
    "events": [
      {"type": "cpu", "value": 90},
      {"type": "memory", "value": 70}
    ]
  },
  {
    "host": "server3",
    "timestamp": "2024-05-25 20:18:00",
    "events": [
      {"type": "cpu", "value": 50}
    ]
  }
]
"#;
    let res = client
        .post("/v1/events/logs?db=public&table=metrics&pipeline_name=one_to_many")
        .header("Content-Type", "application/json")
        .body(data_body2)
        .send()
        .await;
    assert_eq!(res.status(), StatusCode::OK);

    // 6. verify total count: 3 (from first batch) + 2 + 1 = 6 rows
    validate_data(
        "test_pipeline_one_to_many_vrl_total_count",
        &client,
        "select count(*) from metrics",
        "[[6]]",
    )
    .await;

    // 7. verify rows per host
    validate_data(
        "test_pipeline_one_to_many_vrl_per_host",
        &client,
        "select host, count(*) as cnt from metrics group by host order by host",
        "[[\"server1\",3],[\"server2\",2],[\"server3\",1]]",
    )
    .await;

    guard.remove_all().await;
}

pub async fn test_pipeline_2(storage_type: StorageType) {
    common_telemetry::init_default_ut_logging();
    let (app, mut guard) = setup_test_http_app_with_frontend(storage_type, "test_pipeline_2").await;

    // handshake
    let client = TestClient::new(app).await;

    let pipeline = r#"
version: 2
processors:
  - date:
      field: time
      formats:
        - "%Y-%m-%d %H:%M:%S%.3f"

transform:
  - field: id1
    type: int32
    index: inverted
  - field: time
    type: time
    index: timestamp
"#;

    // 1. create pipeline
    let res = client
        .post("/v1/events/pipelines/root")
        .header("Content-Type", "application/x-yaml")
        .body(pipeline)
        .send()
        .await;

    assert_eq!(res.status(), StatusCode::OK);

    // 2. write data
    let data_body = r#"
[
  {
    "id1": "123",
    "id2": "2436",
    "time": "2024-05-25 20:16:37.217"
  }
]
"#;
    let res = client
        .post("/v1/events/logs?db=public&table=d_table&pipeline_name=root")
        .header("Content-Type", "application/json")
        .body(data_body)
        .send()
        .await;
    assert_eq!(res.status(), StatusCode::OK);

    // CREATE TABLE IF NOT EXISTS "d_table" (
    //     "id1" INT NULL INVERTED INDEX,
    //     "time" TIMESTAMP(9) NOT NULL,
    //     "id2" STRING NULL,
    //     TIME INDEX ("time")
    //   )
    //   ENGINE=mito
    //   WITH(
    //     'comment' = 'Created on insertion',
    //     append_mode = 'true'
    //   )
    validate_data(
        "test_pipeline_2_schema",
        &client,
        "show create table d_table",
        "[[\"d_table\",\"CREATE TABLE IF NOT EXISTS \\\"d_table\\\" (\\n  \\\"id1\\\" INT NULL INVERTED INDEX,\\n  \\\"time\\\" TIMESTAMP(9) NOT NULL,\\n  \\\"id2\\\" STRING NULL,\\n  TIME INDEX (\\\"time\\\")\\n)\\n\\nENGINE=mito\\nWITH(\\n  'comment' = 'Created on insertion',\\n  append_mode = 'true'\\n)\"]]",
    )
    .await;

    validate_data(
        "test_pipeline_2_data",
        &client,
        "select * from d_table",
        "[[123,1716668197217000000,\"2436\"]]",
    )
    .await;

    guard.remove_all().await;
}

pub async fn test_identity_pipeline_with_flatten(store_type: StorageType) {
    common_telemetry::init_default_ut_logging();
    let (app, mut guard) =
        setup_test_http_app_with_frontend(store_type, "test_identity_pipeline_with_flatten").await;

    let client = TestClient::new(app).await;
    let body = r#"{"__time__":1453809242,"__topic__":"","__source__":"10.170.***.***","ip":"10.200.**.***","time":"26/Jan/2016:19:54:02 +0800","url":"POST/PutData?Category=YunOsAccountOpLog&AccessKeyId=<yourAccessKeyId>&Date=Fri%2C%2028%20Jun%202013%2006%3A53%3A30%20GMT&Topic=raw&Signature=<yourSignature>HTTP/1.1","status":"200","user-agent":"aliyun-sdk-java","custom_map":{"value_a":["a","b","c"],"value_b":"b"}}"#;

    let res = send_req(
        &client,
        vec![
            (
                HeaderName::from_static("content-type"),
                HeaderValue::from_static("application/json"),
            ),
            (
                HeaderName::from_static("x-greptime-pipeline-params"),
                HeaderValue::from_static("flatten_json_object=true"),
            ),
        ],
        "/v1/ingest?table=logs&pipeline_name=greptime_identity",
        body.as_bytes().to_vec(),
        false,
    )
    .await;

    assert_eq!(StatusCode::OK, res.status());

    let expected = r#"[["greptime_timestamp","TimestampNanosecond","PRI","NO","","TIMESTAMP"],["__source__","String","","YES","","FIELD"],["__time__","Int64","","YES","","FIELD"],["__topic__","String","","YES","","FIELD"],["custom_map.value_a","String","","YES","","FIELD"],["custom_map.value_b","String","","YES","","FIELD"],["ip","String","","YES","","FIELD"],["status","String","","YES","","FIELD"],["time","String","","YES","","FIELD"],["url","String","","YES","","FIELD"],["user-agent","String","","YES","","FIELD"]]"#;
    validate_data(
        "test_identity_pipeline_with_flatten_desc_logs",
        &client,
        "desc logs",
        expected,
    )
    .await;

    let expected = "[[\"[\\\"a\\\",\\\"b\\\",\\\"c\\\"]\"]]";
    validate_data(
        "test_identity_pipeline_with_flatten_select_json",
        &client,
        "select `custom_map.value_a` from logs",
        expected,
    )
    .await;

    guard.remove_all().await;
}

pub async fn test_identity_pipeline_with_custom_ts(store_type: StorageType) {
    common_telemetry::init_default_ut_logging();
    let (app, mut guard) =
        setup_test_http_app_with_frontend(store_type, "test_identity_pipeline_with_custom_ts")
            .await;

    let client = TestClient::new(app).await;
    let body = r#"
    [{"__time__":1453809242,"__source__":"10.170.***.***", "__name__":"hello"},
    {"__time__":1453809252,"__source__":"10.170.***.***"}]
    "#;

    let res = send_req(
        &client,
        vec![(
            HeaderName::from_static("content-type"),
            HeaderValue::from_static("application/json"),
        )],
        "/v1/ingest?table=logs&pipeline_name=greptime_identity&custom_time_index=__time__;epoch;s",
        body.as_bytes().to_vec(),
        false,
    )
    .await;
    assert_eq!(StatusCode::OK, res.status());

    let expected = r#"[["__time__","TimestampSecond","PRI","NO","","TIMESTAMP"],["__name__","String","","YES","","FIELD"],["__source__","String","","YES","","FIELD"]]"#;
    validate_data(
        "test_identity_pipeline_with_custom_ts_desc_logs",
        &client,
        "desc logs",
        expected,
    )
    .await;

    let expected = r#"[[1453809242,"hello","10.170.***.***"],[1453809252,null,"10.170.***.***"]]"#;
    validate_data(
        "test_identity_pipeline_with_custom_ts_data",
        &client,
        "select * from logs",
        expected,
    )
    .await;

    // drop table
    let res = client.get("/v1/sql?sql=drop table logs").send().await;
    assert_eq!(res.status(), StatusCode::OK);

    let body = r#"
    [{"__time__":"2019-01-16 02:42:01+08:00","__source__":"10.170.***.***"},
    {"__time__":"2019-01-16 02:42:04+08:00","__source__":"10.170.***.***", "__name__":"hello"}]
    "#;

    let res = send_req(
        &client,
        vec![(
            HeaderName::from_static("content-type"),
            HeaderValue::from_static("application/json"),
        )],
        "/v1/ingest?table=logs&pipeline_name=greptime_identity&custom_time_index=__time__;datestr;%Y-%m-%d %H:%M:%S%z",
        body.as_bytes().to_vec(),
        false,
    )
    .await;
    assert_eq!(StatusCode::OK, res.status());

    let expected = r#"[["__time__","TimestampNanosecond","PRI","NO","","TIMESTAMP"],["__source__","String","","YES","","FIELD"],["__name__","String","","YES","","FIELD"]]"#;
    validate_data(
        "test_identity_pipeline_with_custom_ts_desc_logs",
        &client,
        "desc logs",
        expected,
    )
    .await;

    let expected = r#"[[1547577721000000000,"10.170.***.***",null],[1547577724000000000,"10.170.***.***","hello"]]"#;
    validate_data(
        "test_identity_pipeline_with_custom_ts_data",
        &client,
        "select * from logs",
        expected,
    )
    .await;

    guard.remove_all().await;
}

pub async fn test_test_pipeline_api(store_type: StorageType) {
    common_telemetry::init_default_ut_logging();
    let (app, mut guard) = setup_test_http_app_with_frontend(store_type, "test_pipeline_api").await;

    // handshake
    let client = TestClient::new(app).await;

    let pipeline_content = r#"
processors:
  - date:
      field: time
      formats:
        - "%Y-%m-%d %H:%M:%S%.3f"
      ignore_missing: true

transform:
  - fields:
      - id1
      - id2
    type: int32
  - fields:
      - type
      - log
      - logger
    type: string
  - field: time
    type: time
    index: timestamp
"#;

    // 1. create pipeline
    let res = client
        .post("/v1/pipelines/test")
        .header("Content-Type", "application/x-yaml")
        .body(pipeline_content)
        .send()
        .await;

    assert_eq!(res.status(), StatusCode::OK);

    let content = res.text().await;

    let content = serde_json::from_str(&content);
    assert!(content.is_ok());
    //  {"execution_time_ms":13,"pipelines":[{"name":"test","version":"2024-07-04 08:31:00.987136"}]}
    let content: Value = content.unwrap();

    let execution_time = content.get("execution_time_ms");
    assert!(execution_time.unwrap().is_number());
    let pipelines = content.get("pipelines");
    let pipelines = pipelines.unwrap().as_array().unwrap();
    assert_eq!(pipelines.len(), 1);
    let pipeline = pipelines.first().unwrap();
    assert_eq!(pipeline.get("name").unwrap(), "test");

    let dryrun_schema = json!([
        {
            "column_type": "FIELD",
            "data_type": "INT32",
            "fulltext": false,
            "name": "id1"
        },
        {
            "column_type": "FIELD",
            "data_type": "INT32",
            "fulltext": false,
            "name": "id2"
        },
        {
            "column_type": "FIELD",
            "data_type": "STRING",
            "fulltext": false,
            "name": "type"
        },
        {
            "column_type": "FIELD",
            "data_type": "STRING",
            "fulltext": false,
            "name": "log"
        },
        {
            "column_type": "FIELD",
            "data_type": "STRING",
            "fulltext": false,
            "name": "logger"
        },
        {
            "column_type": "TIMESTAMP",
            "data_type": "TIMESTAMP_NANOSECOND",
            "fulltext": false,
            "name": "time"
        }
    ]);
    let dryrun_rows = json!([
        [
            {
                "data_type": "INT32",
                "key": "id1",
                "semantic_type": "FIELD",
                "value": 2436
            },
            {
                "data_type": "INT32",
                "key": "id2",
                "semantic_type": "FIELD",
                "value": 2528
            },
            {
                "data_type": "STRING",
                "key": "type",
                "semantic_type": "FIELD",
                "value": "I"
            },
            {
                "data_type": "STRING",
                "key": "log",
                "semantic_type": "FIELD",
                "value": "ClusterAdapter:enter sendTextDataToCluster"
            },
            {
                "data_type": "STRING",
                "key": "logger",
                "semantic_type": "FIELD",
                "value": "INTERACT.MANAGER"
            },
            {
                "data_type": "TIMESTAMP_NANOSECOND",
                "key": "time",
                "semantic_type": "TIMESTAMP",
                "value": 1716668197217000000i64
            }
        ],
        [
            {
                "data_type": "INT32",
                "key": "id1",
                "semantic_type": "FIELD",
                "value": 1111
            },
            {
                "data_type": "INT32",
                "key": "id2",
                "semantic_type": "FIELD",
                "value": 2222
            },
            {
                "data_type": "STRING",
                "key": "type",
                "semantic_type": "FIELD",
                "value": "D"
            },
            {
                "data_type": "STRING",
                "key": "log",
                "semantic_type": "FIELD",
                "value": "ClusterAdapter:enter sendTextDataToCluster ggg"
            },
            {
                "data_type": "STRING",
                "key": "logger",
                "semantic_type": "FIELD",
                "value": "INTERACT.MANAGER"
            },
            {
                "data_type": "TIMESTAMP_NANOSECOND",
                "key": "time",
                "semantic_type": "TIMESTAMP",
                "value": 1716668198217000000i64
            }
        ]
    ]);
    {
        // test original api
        let data_body = r#"
        [
          {
            "id1": "2436",
            "id2": "2528",
            "logger": "INTERACT.MANAGER",
            "type": "I",
            "time": "2024-05-25 20:16:37.217",
            "log": "ClusterAdapter:enter sendTextDataToCluster"
          },
         {
            "id1": "1111",
            "id2": "2222",
            "logger": "INTERACT.MANAGER",
            "type": "D",
            "time": "2024-05-25 20:16:38.217",
            "log": "ClusterAdapter:enter sendTextDataToCluster ggg"
          }
        ]
        "#;
        let res = client
            .post("/v1/pipelines/_dryrun?pipeline_name=test")
            .header("Content-Type", "application/json")
            .body(data_body)
            .send()
            .await;
        assert_eq!(res.status(), StatusCode::OK);
        let body: Value = res.json().await;
        let schema = &body[0]["schema"];
        let rows = &body[0]["rows"];
        assert_eq!(schema, &dryrun_schema);
        assert_eq!(rows, &dryrun_rows);
    }
    {
        // test new api specify pipeline via pipeline_name
        let data = r#"[
                {
                "id1": "2436",
                "id2": "2528",
                "logger": "INTERACT.MANAGER",
                "type": "I",
                "time": "2024-05-25 20:16:37.217",
                "log": "ClusterAdapter:enter sendTextDataToCluster"
                },
                {
                "id1": "1111",
                "id2": "2222",
                "logger": "INTERACT.MANAGER",
                "type": "D",
                "time": "2024-05-25 20:16:38.217",
                "log": "ClusterAdapter:enter sendTextDataToCluster ggg"
                }
            ]"#;
        let body = json!({"pipeline_name":"test","data":data});
        let res = client
            .post("/v1/pipelines/_dryrun")
            .header("Content-Type", "application/json")
            .body(body.to_string())
            .send()
            .await;
        assert_eq!(res.status(), StatusCode::OK);
        let body: Value = res.json().await;
        let schema = &body[0]["schema"];
        let rows = &body[0]["rows"];
        assert_eq!(schema, &dryrun_schema);
        assert_eq!(rows, &dryrun_rows);
    }
    {
        let pipeline_content_for_text = r#"
processors:
  - dissect:
      fields:
        - message
      patterns:
        - "%{id1} %{id2} %{logger} %{type} \"%{time}\" \"%{log}\""
  - date:
      field: time
      formats:
        - "%Y-%m-%d %H:%M:%S%.3f"
      ignore_missing: true

transform:
  - fields:
      - id1
      - id2
    type: int32
  - fields:
      - type
      - log
      - logger
    type: string
  - field: time
    type: time
    index: timestamp
"#;

        // test new api specify pipeline via pipeline raw data
        let data = r#"[
            {
            "id1": "2436",
            "id2": "2528",
            "logger": "INTERACT.MANAGER",
            "type": "I",
            "time": "2024-05-25 20:16:37.217",
            "log": "ClusterAdapter:enter sendTextDataToCluster"
            },
            {
            "id1": "1111",
            "id2": "2222",
            "logger": "INTERACT.MANAGER",
            "type": "D",
            "time": "2024-05-25 20:16:38.217",
            "log": "ClusterAdapter:enter sendTextDataToCluster ggg"
            }
        ]"#;
        let mut body = json!({
        "data": data
        });
        body["pipeline"] = json!(pipeline_content);
        let res = client
            .post("/v1/pipelines/_dryrun")
            .header("Content-Type", "application/json")
            .body(body.to_string())
            .send()
            .await;
        assert_eq!(res.status(), StatusCode::OK);
        let body: Value = res.json().await;
        let schema = &body[0]["schema"];
        let rows = &body[0]["rows"];
        assert_eq!(schema, &dryrun_schema);
        assert_eq!(rows, &dryrun_rows);
        let mut body_for_text = json!({
            "data": r#"2436 2528 INTERACT.MANAGER I "2024-05-25 20:16:37.217" "ClusterAdapter:enter sendTextDataToCluster"
1111 2222 INTERACT.MANAGER D "2024-05-25 20:16:38.217" "ClusterAdapter:enter sendTextDataToCluster ggg"
"#,
        });
        body_for_text["pipeline"] = json!(pipeline_content_for_text);
        body_for_text["data_type"] = json!("text/plain");
        let ndjson_content = r#"{"id1":"2436","id2":"2528","logger":"INTERACT.MANAGER","type":"I","time":"2024-05-25 20:16:37.217","log":"ClusterAdapter:enter sendTextDataToCluster"}
{"id1":"1111","id2":"2222","logger":"INTERACT.MANAGER","type":"D","time":"2024-05-25 20:16:38.217","log":"ClusterAdapter:enter sendTextDataToCluster ggg"}
"#;
        let body_for_ndjson = json!({
            "pipeline":pipeline_content,
            "data_type": "application/x-ndjson",
            "data": ndjson_content,
        });
        let res = client
            .post("/v1/pipelines/_dryrun")
            .header("Content-Type", "application/json")
            .body(body_for_ndjson.to_string())
            .send()
            .await;
        assert_eq!(res.status(), StatusCode::OK);
        let body: Value = res.json().await;
        let schema = &body[0]["schema"];
        let rows = &body[0]["rows"];
        assert_eq!(schema, &dryrun_schema);
        assert_eq!(rows, &dryrun_rows);

        body_for_text["data_type"] = json!("application/yaml");
        let res = client
            .post("/v1/pipelines/_dryrun")
            .header("Content-Type", "application/json")
            .body(body_for_text.to_string())
            .send()
            .await;
        assert_eq!(res.status(), StatusCode::BAD_REQUEST);
        let body: Value = res.json().await;
        assert_eq!(
            body["error"],
            json!(
                "Invalid request parameter: invalid content type: application/yaml, expected: one of application/json, application/x-json-stream, application/x-ndjson, text/plain"
            )
        );

        body_for_text["data_type"] = json!("application/json");
        let res = client
            .post("/v1/pipelines/_dryrun")
            .header("Content-Type", "application/json")
            .body(body_for_text.to_string())
            .send()
            .await;
        assert_eq!(res.status(), StatusCode::BAD_REQUEST);
        let body: Value = res.json().await;
        assert_eq!(
            body["error"],
            json!(
                "Invalid request parameter: json format error, please check the date is valid JSON."
            )
        );

        body_for_text["data_type"] = json!("text/plain");
        let res = client
            .post("/v1/pipelines/_dryrun")
            .header("Content-Type", "application/json")
            .body(body_for_text.to_string())
            .send()
            .await;
        assert_eq!(res.status(), StatusCode::OK);
        let body: Value = res.json().await;

        let schema = &body[0]["schema"];
        let rows = &body[0]["rows"];
        assert_eq!(schema, &dryrun_schema);
        assert_eq!(rows, &dryrun_rows);
    }
    {
        // failback to old version api
        // not pipeline and pipeline_name in the body
        let body = json!({
        "data": [
            {
            "id1": "2436",
            "id2": "2528",
            "logger": "INTERACT.MANAGER",
            "type": "I",
            "time": "2024-05-25 20:16:37.217",
            "log": "ClusterAdapter:enter sendTextDataToCluster\\n"
            },
            {
            "id1": "1111",
            "id2": "2222",
            "logger": "INTERACT.MANAGER",
            "type": "D",
            "time": "2024-05-25 20:16:38.217",
            "log": "ClusterAdapter:enter sendTextDataToCluster ggg"
            }
        ]
        });
        let res = client
            .post("/v1/pipelines/_dryrun")
            .header("Content-Type", "application/json")
            .body(body.to_string())
            .send()
            .await;
        assert_eq!(res.status(), StatusCode::BAD_REQUEST);
    }
    {
        // the dryrun API accepts at most 10 rows
        let rows = (0..11)
            .map(|i| {
                json!({
                    "id1": "2436",
                    "id2": "2528",
                    "logger": "INTERACT.MANAGER",
                    "type": "I",
                    "time": "2024-05-25 20:16:37.217",
                    "log": format!("row {i}")
                })
            })
            .collect::<Vec<_>>();
        let data = Value::Array(rows).to_string();
        let expected =
            json!("Invalid request parameter: dryrun data must not exceed 10 rows, got 11");

        let body = json!({"pipeline_name": "test", "data": data});
        let res = client
            .post("/v1/pipelines/_dryrun")
            .header("Content-Type", "application/json")
            .body(body.to_string())
            .send()
            .await;
        assert_eq!(res.status(), StatusCode::BAD_REQUEST);
        let body: Value = res.json().await;
        assert_eq!(body["error"], expected);

        let res = client
            .post("/v1/pipelines/_dryrun?pipeline_name=test")
            .header("Content-Type", "application/json")
            .body(data)
            .send()
            .await;
        assert_eq!(res.status(), StatusCode::BAD_REQUEST);
        let body: Value = res.json().await;
        assert_eq!(body["error"], expected);
    }
    guard.remove_all().await;
}

pub async fn test_plain_text_ingestion(store_type: StorageType) {
    common_telemetry::init_default_ut_logging();
    let (app, mut guard) = setup_test_http_app_with_frontend(store_type, "test_pipeline_api").await;

    // handshake
    let client = TestClient::new(app).await;

    let body = r#"
processors:
  - dissect:
      fields:
        - message
      patterns:
        - "%{+ts} %{+ts} %{content}"
  - date:
      fields:
        - ts
      formats:
        - "%Y-%m-%d %H:%M:%S%.3f"

transform:
  - fields:
      - content
    type: string
  - field: ts
    type: time
    index: timestamp
"#;

    // 1. create pipeline
    let res = client
        .post("/v1/pipelines/test")
        .header("Content-Type", "application/x-yaml")
        .body(body)
        .send()
        .await;

    assert_eq!(res.status(), StatusCode::OK);

    let content = res.text().await;

    let content = serde_json::from_str(&content);
    assert!(content.is_ok());
    //  {"execution_time_ms":13,"pipelines":[{"name":"test","version":"2024-07-04 08:31:00.987136"}]}
    let content: Value = content.unwrap();

    let version_str = content
        .get("pipelines")
        .unwrap()
        .as_array()
        .unwrap()
        .first()
        .unwrap()
        .get("version")
        .unwrap()
        .as_str()
        .unwrap()
        .to_string();
    assert!(!version_str.is_empty());

    // 2. write data
    let data_body = r#"
2024-05-25 20:16:37.217 hello
2024-05-25 20:16:37.218 hello world
"#;
    let res = client
        .post("/v1/ingest?db=public&table=logs1&pipeline_name=test")
        .header("Content-Type", "text/plain")
        .body(data_body)
        .send()
        .await;
    assert_eq!(res.status(), StatusCode::OK);

    // 3. select data
    let res = client.get("/v1/sql?sql=select * from logs1").send().await;
    assert_eq!(res.status(), StatusCode::OK);
    let resp = res.text().await;

    let v = get_rows_from_output(&resp);

    assert_eq!(
        v,
        r#"[["hello",1716668197217000000],["hello world",1716668197218000000]]"#,
    );

    guard.remove_all().await;
}

pub async fn test_json_stream_ingestion(store_type: StorageType) {
    common_telemetry::init_default_ut_logging();
    let (app, mut guard) =
        setup_test_http_app_with_frontend(store_type, "test_json_stream_ingestion").await;

    // handshake
    let client = TestClient::new(app).await;

    let pipeline_body = r#"
processors:
  - date:
      field: time
      formats:
        - "%Y-%m-%d %H:%M:%S%.3f"
transform:
  - field: message
    type: string
  - field: time
    type: time
    index: timestamp
"#;

    // 1. create pipeline
    let res = client
        .post("/v1/pipelines/test")
        .header("Content-Type", "application/x-yaml")
        .body(pipeline_body)
        .send()
        .await;
    assert_eq!(res.status(), StatusCode::OK);

    // 2. write data as concatenated JSON (the `json_stream` format of fluentbit)
    let data_body = r#"{"time": "2024-05-25 20:16:37.217", "message": "hello"}{"time": "2024-05-25 20:16:37.218", "message": "hello world"}"#;
    let res = client
        .post("/v1/ingest?db=public&table=logs1&pipeline_name=test")
        .header("Content-Type", "application/x-json-stream")
        .body(data_body)
        .send()
        .await;
    assert_eq!(res.status(), StatusCode::OK);

    // 3. check data
    validate_data(
        "json_stream_ingestion",
        &client,
        "select message, time from logs1",
        r#"[["hello",1716668197217000000],["hello world",1716668197218000000]]"#,
    )
    .await;

    guard.remove_all().await;
}

pub async fn test_pipeline_auto_transform(store_type: StorageType) {
    common_telemetry::init_default_ut_logging();
    let (app, mut guard) =
        setup_test_http_app_with_frontend(store_type, "test_pipeline_auto_transform").await;

    // handshake
    let client = TestClient::new(app).await;

    let body = r#"
processors:
  - dissect:
      fields:
        - message
      patterns:
        - "%{+ts} %{+ts} %{http_status_code} %{content}"
  - date:
      fields:
        - ts
      formats:
        - "%Y-%m-%d %H:%M:%S%.3f"
"#;

    // 1. create pipeline
    let res = client
        .post("/v1/pipelines/test")
        .header("Content-Type", "application/x-yaml")
        .body(body)
        .send()
        .await;

    assert_eq!(res.status(), StatusCode::OK);

    // 2. write data
    let data_body = r#"
2024-05-25 20:16:37.217 404 hello
2024-05-25 20:16:37.218 200 hello world
"#;
    let res = client
        .post("/v1/ingest?db=public&table=logs1&pipeline_name=test")
        .header("Content-Type", "text/plain")
        .body(data_body)
        .send()
        .await;
    assert_eq!(res.status(), StatusCode::OK);

    // 3. select data
    let expected = "[[1716668197217000000,\"hello\",\"404\",\"2024-05-25 20:16:37.217 404 hello\"],[1716668197218000000,\"hello world\",\"200\",\"2024-05-25 20:16:37.218 200 hello world\"]]";
    validate_data(
        "test_pipeline_auto_transform",
        &client,
        "select * from logs1",
        expected,
    )
    .await;

    guard.remove_all().await;
}

pub async fn test_pipeline_auto_transform_with_select(store_type: StorageType) {
    common_telemetry::init_default_ut_logging();
    let (app, mut guard) =
        setup_test_http_app_with_frontend(store_type, "test_pipeline_auto_transform_with_select")
            .await;

    // handshake
    let client = TestClient::new(app).await;
    let data_body = r#"
2024-05-25 20:16:37.217 404 hello
2024-05-25 20:16:37.218 200 hello world"#;

    // select include
    {
        let body = r#"
        processors:
          - dissect:
              fields:
                - message
              patterns:
                - "%{+ts} %{+ts} %{http_status_code} %{content}"
          - date:
              fields:
                - ts
              formats:
                - "%Y-%m-%d %H:%M:%S%.3f"
          - select:
              fields:
                - ts
                - http_status_code
        "#;

        // 1. create pipeline
        let res = client
            .post("/v1/pipelines/test")
            .header("Content-Type", "application/x-yaml")
            .body(body)
            .send()
            .await;

        assert_eq!(res.status(), StatusCode::OK);

        // 2. write data
        let res = client
            .post("/v1/ingest?db=public&table=logs1&pipeline_name=test")
            .header("Content-Type", "text/plain")
            .body(data_body)
            .send()
            .await;
        assert_eq!(res.status(), StatusCode::OK);

        // 3. select data
        let expected = "[[1716668197217000000,\"404\"],[1716668197218000000,\"200\"]]";
        validate_data(
            "test_pipeline_auto_transform_with_select",
            &client,
            "select * from logs1",
            expected,
        )
        .await;
    }

    // select include rename
    {
        let body = r#"
        processors:
          - dissect:
              fields:
                - message
              patterns:
                - "%{+ts} %{+ts} %{http_status_code} %{content}"
          - date:
              fields:
                - ts
              formats:
                - "%Y-%m-%d %H:%M:%S%.3f"
          - select:
              fields:
                - ts
                - key: http_status_code
                  rename_to: s_code
        "#;

        // 1. create pipeline
        let res = client
            .post("/v1/pipelines/test2")
            .header("Content-Type", "application/x-yaml")
            .body(body)
            .send()
            .await;

        assert_eq!(res.status(), StatusCode::OK);

        // 2. write data
        let res = client
            .post("/v1/ingest?db=public&table=logs2&pipeline_name=test2")
            .header("Content-Type", "text/plain")
            .body(data_body)
            .send()
            .await;
        assert_eq!(res.status(), StatusCode::OK);

        // 3. check schema
        let expected = "[[\"ts\",\"TimestampNanosecond\",\"PRI\",\"NO\",\"\",\"TIMESTAMP\"],[\"s_code\",\"String\",\"\",\"YES\",\"\",\"FIELD\"]]";
        validate_data(
            "test_pipeline_auto_transform_with_select_rename",
            &client,
            "desc table logs2",
            expected,
        )
        .await;

        // 4. check data
        let expected = "[[1716668197217000000,\"404\"],[1716668197218000000,\"200\"]]";
        validate_data(
            "test_pipeline_auto_transform_with_select_rename",
            &client,
            "select * from logs2",
            expected,
        )
        .await;
    }

    // select exclude
    {
        let body = r#"
            processors:
              - dissect:
                  fields:
                    - message
                  patterns:
                    - "%{+ts} %{+ts} %{http_status_code} %{content}"
              - date:
                  fields:
                    - ts
                  formats:
                    - "%Y-%m-%d %H:%M:%S%.3f"
              - select:
                  type: exclude
                  fields:
                    - http_status_code
            "#;

        // 1. create pipeline
        let res = client
            .post("/v1/pipelines/test3")
            .header("Content-Type", "application/x-yaml")
            .body(body)
            .send()
            .await;

        assert_eq!(res.status(), StatusCode::OK);

        // 2. write data
        let res = client
            .post("/v1/ingest?db=public&table=logs3&pipeline_name=test3")
            .header("Content-Type", "text/plain")
            .body(data_body)
            .send()
            .await;
        assert_eq!(res.status(), StatusCode::OK);

        // 3. check schema
        let expected = "[[\"ts\",\"TimestampNanosecond\",\"PRI\",\"NO\",\"\",\"TIMESTAMP\"],[\"content\",\"String\",\"\",\"YES\",\"\",\"FIELD\"],[\"message\",\"String\",\"\",\"YES\",\"\",\"FIELD\"]]";
        validate_data(
            "test_pipeline_auto_transform_with_select_rename",
            &client,
            "desc table logs3",
            expected,
        )
        .await;

        // 4. check data
        let expected = "[[1716668197217000000,\"hello\",\"2024-05-25 20:16:37.217 404 hello\"],[1716668197218000000,\"hello world\",\"2024-05-25 20:16:37.218 200 hello world\"]]";
        validate_data(
            "test_pipeline_auto_transform_with_select_rename",
            &client,
            "select * from logs3",
            expected,
        )
        .await;
    }

    guard.remove_all().await;
}

#[apply(both_deployment_cases)]
async fn test_otlp_metrics_skip_wal(distributed: bool) {
    let mut cases = Vec::new();
    let metrics: ExportMetricsServiceRequest = serde_json::from_value(json!({
        "resourceMetrics":[{"scopeMetrics":[{"metrics":[{"name":"wal_otlp", "gauge":{"dataPoints":[{"timeUnixNano":"1700000000000000000","asDouble":1.0}]}}]}]}]
    })).unwrap();
    cases.push(HttpWalCase::new(
        "OTLP metrics",
        "/v1/otlp/v1/metrics",
        "application/x-protobuf",
        metrics.encode_to_vec(),
    ));
    check_http_skip_wal("otlp_metrics", &cases, distributed).await;
}

pub async fn test_otlp_metrics_new(store_type: StorageType) {
    // init
    common_telemetry::init_default_ut_logging();
    let (app, mut guard) =
        setup_test_http_app_with_frontend(store_type, "test_otlp_metrics_new").await;

    let content = r#"
{"resourceMetrics":[{"resource":{"attributes":[{"key":"host.arch","value":{"stringValue":"arm64"}},{"key":"os.type","value":{"stringValue":"darwin"}},{"key":"os.version","value":{"stringValue":"25.0.0"}},{"key":"service.name","value":{"stringValue":"claude-code"}},{"key":"service.version","value":{"stringValue":"1.0.62"}}],"droppedAttributesCount":0},"scopeMetrics":[{"scope":{"name":"com.anthropic.claude_code","version":"1.0.62","attributes":[],"droppedAttributesCount":0},"metrics":[{"name":"claude_code.cost.usage","description":"Cost of the Claude Code session","unit":"USD","metadata":[],"sum":{"dataPoints":[{"attributes":[{"key":"user.id","value":{"stringValue":"6DA02FD9-B5C5-4E61-9355-9FE8EC9A0CF4"}},{"key":"session.id","value":{"stringValue":"736525A3-F5D4-496B-933E-827AF23A5B97"}},{"key":"terminal.type","value":{"stringValue":"ghostty"}},{"key":"model","value":{"stringValue":"claude-3-5-haiku-20241022"}}],"startTimeUnixNano":"1753780502453000000","timeUnixNano":"1753780559836000000","exemplars":[],"flags":0,"asDouble":0.0052544},{"attributes":[{"key":"user.id","value":{"stringValue":"6DA02FD9-B5C5-4E61-9355-9FE8EC9A0CF4"}},{"key":"session.id","value":{"stringValue":"736525A3-F5D4-496B-933E-827AF23A5B97"}},{"key":"terminal.type","value":{"stringValue":"ghostty"}},{"key":"model","value":{"stringValue":"claude-sonnet-4-20250514"}}],"startTimeUnixNano":"1753780513420000000","timeUnixNano":"1753780559836000000","exemplars":[],"flags":0,"asDouble":2.244618}],"aggregationTemporality":1,"isMonotonic":true}},{"name":"claude_code.token.usage","description":"Number of tokens used","unit":"tokens","metadata":[],"sum":{"dataPoints":[{"attributes":[{"key":"user.id","value":{"stringValue":"6DA02FD9-B5C5-4E61-9355-9FE8EC9A0CF4"}},{"key":"session.id","value":{"stringValue":"736525A3-F5D4-496B-933E-827AF23A5B97"}},{"key":"terminal.type","value":{"stringValue":"ghostty"}},{"key":"type","value":{"stringValue":"input"}},{"key":"model","value":{"stringValue":"claude-3-5-haiku-20241022"}}],"startTimeUnixNano":"1753780502453000000","timeUnixNano":"1753780559836000000","exemplars":[],"flags":0,"asDouble":6208.0},{"attributes":[{"key":"user.id","value":{"stringValue":"6DA02FD9-B5C5-4E61-9355-9FE8EC9A0CF4"}},{"key":"session.id","value":{"stringValue":"736525A3-F5D4-496B-933E-827AF23A5B97"}},{"key":"terminal.type","value":{"stringValue":"ghostty"}},{"key":"type","value":{"stringValue":"output"}},{"key":"model","value":{"stringValue":"claude-3-5-haiku-20241022"}}],"startTimeUnixNano":"1753780502453000000","timeUnixNano":"1753780559836000000","exemplars":[],"flags":0,"asDouble":72.0},{"attributes":[{"key":"user.id","value":{"stringValue":"6DA02FD9-B5C5-4E61-9355-9FE8EC9A0CF4"}},{"key":"session.id","value":{"stringValue":"736525A3-F5D4-496B-933E-827AF23A5B97"}},{"key":"terminal.type","value":{"stringValue":"ghostty"}},{"key":"type","value":{"stringValue":"cacheRead"}},{"key":"model","value":{"stringValue":"claude-3-5-haiku-20241022"}}],"startTimeUnixNano":"1753780502453000000","timeUnixNano":"1753780559836000000","exemplars":[],"flags":0,"asDouble":0.0},{"attributes":[{"key":"user.id","value":{"stringValue":"6DA02FD9-B5C5-4E61-9355-9FE8EC9A0CF4"}},{"key":"session.id","value":{"stringValue":"736525A3-F5D4-496B-933E-827AF23A5B97"}},{"key":"terminal.type","value":{"stringValue":"ghostty"}},{"key":"type","value":{"stringValue":"cacheCreation"}},{"key":"model","value":{"stringValue":"claude-3-5-haiku-20241022"}}],"startTimeUnixNano":"1753780502453000000","timeUnixNano":"1753780559836000000","exemplars":[],"flags":0,"asDouble":0.0},{"attributes":[{"key":"user.id","value":{"stringValue":"6DA02FD9-B5C5-4E61-9355-9FE8EC9A0CF4"}},{"key":"session.id","value":{"stringValue":"736525A3-F5D4-496B-933E-827AF23A5B97"}},{"key":"terminal.type","value":{"stringValue":"ghostty"}},{"key":"type","value":{"stringValue":"input"}},{"key":"model","value":{"stringValue":"claude-sonnet-4-20250514"}}],"startTimeUnixNano":"1753780513420000000","timeUnixNano":"1753780559836000000","exemplars":[],"flags":0,"asDouble":743056.0},{"attributes":[{"key":"user.id","value":{"stringValue":"6DA02FD9-B5C5-4E61-9355-9FE8EC9A0CF4"}},{"key":"session.id","value":{"stringValue":"736525A3-F5D4-496B-933E-827AF23A5B97"}},{"key":"terminal.type","value":{"stringValue":"ghostty"}},{"key":"type","value":{"stringValue":"output"}},{"key":"model","value":{"stringValue":"claude-sonnet-4-20250514"}}],"startTimeUnixNano":"1753780513420000000","timeUnixNano":"1753780559836000000","exemplars":[],"flags":0,"asDouble":1030.0},{"attributes":[{"key":"user.id","value":{"stringValue":"6DA02FD9-B5C5-4E61-9355-9FE8EC9A0CF4"}},{"key":"session.id","value":{"stringValue":"736525A3-F5D4-496B-933E-827AF23A5B97"}},{"key":"terminal.type","value":{"stringValue":"ghostty"}},{"key":"type","value":{"stringValue":"cacheRead"}},{"key":"model","value":{"stringValue":"claude-sonnet-4-20250514"}}],"startTimeUnixNano":"1753780513420000000","timeUnixNano":"1753780559836000000","exemplars":[],"flags":0,"asDouble":0.0},{"attributes":[{"key":"user.id","value":{"stringValue":"6DA02FD9-B5C5-4E61-9355-9FE8EC9A0CF4"}},{"key":"session.id","value":{"stringValue":"736525A3-F5D4-496B-933E-827AF23A5B97"}},{"key":"terminal.type","value":{"stringValue":"ghostty"}},{"key":"type","value":{"stringValue":"cacheCreation"}},{"key":"model","value":{"stringValue":"claude-sonnet-4-20250514"}}],"startTimeUnixNano":"1753780513420000000","timeUnixNano":"1753780559836000000","exemplars":[],"flags":0,"asDouble":0.0}],"aggregationTemporality":1,"isMonotonic":true}}],"schemaUrl":""}],"schemaUrl":""}]}
    "#;

    let req: ExportMetricsServiceRequest = serde_json::from_str(content).unwrap();
    let body = req.encode_to_vec();

    // handshake
    let client = TestClient::new(app).await;

    // write metrics data
    // with scope attrs and all resource attrs
    let res = send_req(
        &client,
        vec![
            (
                HeaderName::from_static("content-type"),
                HeaderValue::from_static("application/x-protobuf"),
            ),
            (
                HeaderName::from_static("x-greptime-otlp-metric-promote-scope-attrs"),
                HeaderValue::from_static("true"),
            ),
            (
                HeaderName::from_static("x-greptime-otlp-metric-promote-all-resource-attrs"),
                HeaderValue::from_static("true"),
            ),
            (
                HeaderName::from_static("x-greptime-otlp-metric-ignore-resource-attrs"),
                HeaderValue::from_static("os.type"),
            ),
        ],
        "/v1/otlp/v1/metrics",
        body.clone(),
        false,
    )
    .await;
    assert_eq!(StatusCode::OK, res.status());

    let expected = "[[\"claude_code_cost_usage_USD_total\"],[\"claude_code_token_usage_tokens_total\"],[\"demo\"],[\"greptime_otel_resource_info\"],[\"greptime_physical_table\"],[\"numbers\"]]";
    validate_data("otlp_metrics_all_tables", &client, "show tables;", expected).await;

    // Metric-engine logical table carries the semantic identity. Match substrings
    // because extra_options ordering is not stable.
    validate_data(
        "otlp_metrics_semantic_identity",
        &client,
        "select count(*) from information_schema.tables where table_name = 'claude_code_cost_usage_USD_total' \
         and create_options like '%greptime.semantic.signal_type=metric%' \
         and create_options like '%greptime.semantic.source=opentelemetry%';",
        "[[1]]",
    )
    .await;
    // OTLP metric type is declared, so Phase 2 stamps `metadata_quality=declared`.
    validate_data(
        "otlp_metrics_metadata_quality_declared",
        &client,
        "select count(*) from information_schema.tables where table_name = 'claude_code_cost_usage_USD_total' \
         and create_options like '%greptime.semantic.metric.metadata_quality=declared%';",
        "[[1]]",
    )
    .await;

    // CREATE TABLE IF NOT EXISTS "claude_code_cost_usage_USD_total" (
    //   "greptime_timestamp" TIMESTAMP(3) NOT NULL,
    //   "greptime_value" DOUBLE NULL,
    //   "host_arch" STRING NULL,
    //   "job" STRING NULL,
    //   "model" STRING NULL,
    //   "os_version" STRING NULL,
    //   "otel_scope_name" STRING NULL,
    //   "otel_scope_schema_url" STRING NULL,
    //   "otel_scope_version" STRING NULL,
    //   "otlp_aggregation_temporality" STRING NULL,
    //   "service_name" STRING NULL,
    //   "service_version" STRING NULL,
    //   "session_id" STRING NULL,
    //   "terminal_type" STRING NULL,
    //   "user_id" STRING NULL,
    //   TIME INDEX ("greptime_timestamp"),
    //   PRIMARY KEY ("host_arch", "job", "model", "os_version", "otel_scope_name", "otel_scope_schema_url", "otel_scope_version", "otlp_aggregation_temporality", "service_name", "service_version", "session_id", "terminal_type", "user_id")
    //   )
    // ENGINE=metric
    // WITH(
    //   'comment' = 'Created on insertion',
    //   on_physical_table = 'greptime_physical_table',
    //   otlp_metric_compat = 'prom'
    // )
    let expected = "[[\"claude_code_cost_usage_USD_total\",\"CREATE TABLE IF NOT EXISTS \\\"claude_code_cost_usage_USD_total\\\" (\\n  \\\"greptime_timestamp\\\" TIMESTAMP(3) NOT NULL,\\n  \\\"greptime_value\\\" DOUBLE NULL,\\n  \\\"host_arch\\\" STRING NULL,\\n  \\\"job\\\" STRING NULL,\\n  \\\"model\\\" STRING NULL,\\n  \\\"os_version\\\" STRING NULL,\\n  \\\"otel_scope_name\\\" STRING NULL,\\n  \\\"otel_scope_schema_url\\\" STRING NULL,\\n  \\\"otel_scope_version\\\" STRING NULL,\\n  \\\"otlp_aggregation_temporality\\\" STRING NULL,\\n  \\\"service_name\\\" STRING NULL,\\n  \\\"service_version\\\" STRING NULL,\\n  \\\"session_id\\\" STRING NULL,\\n  \\\"terminal_type\\\" STRING NULL,\\n  \\\"user_id\\\" STRING NULL,\\n  TIME INDEX (\\\"greptime_timestamp\\\"),\\n  PRIMARY KEY (\\\"host_arch\\\", \\\"job\\\", \\\"model\\\", \\\"os_version\\\", \\\"otel_scope_name\\\", \\\"otel_scope_schema_url\\\", \\\"otel_scope_version\\\", \\\"otlp_aggregation_temporality\\\", \\\"service_name\\\", \\\"service_version\\\", \\\"session_id\\\", \\\"terminal_type\\\", \\\"user_id\\\")\\n)\\n\\nENGINE=metric\\nWITH(\\n  'comment' = 'Created on insertion',\\n  'greptime.semantic.metric.metadata_quality' = 'declared',\\n  'greptime.semantic.metric.original_name' = 'claude_code.cost.usage',\\n  'greptime.semantic.metric.temporality' = 'delta',\\n  'greptime.semantic.metric.type' = 'counter',\\n  'greptime.semantic.metric.unit' = 'USD',\\n  'greptime.semantic.signal_type' = 'metric',\\n  'greptime.semantic.source' = 'opentelemetry',\\n  on_physical_table = 'greptime_physical_table',\\n  otlp_metric_compat = 'prom'\\n)\"]]";
    validate_data(
        "otlp_metrics_all_show_create_table",
        &client,
        "show create table `claude_code_cost_usage_USD_total`;",
        expected,
    )
    .await;

    // select metrics data
    let expected = "[[1753780559836,2.244618,\"arm64\",\"claude-code\",\"claude-sonnet-4-20250514\",\"25.0.0\",\"com.anthropic.claude_code\",\"\",\"1.0.62\",\"delta\",\"claude-code\",\"1.0.62\",\"736525A3-F5D4-496B-933E-827AF23A5B97\",\"ghostty\",\"6DA02FD9-B5C5-4E61-9355-9FE8EC9A0CF4\"],[1753780559836,0.0052544,\"arm64\",\"claude-code\",\"claude-3-5-haiku-20241022\",\"25.0.0\",\"com.anthropic.claude_code\",\"\",\"1.0.62\",\"delta\",\"claude-code\",\"1.0.62\",\"736525A3-F5D4-496B-933E-827AF23A5B97\",\"ghostty\",\"6DA02FD9-B5C5-4E61-9355-9FE8EC9A0CF4\"]]";
    validate_data(
        "otlp_metrics_all_select",
        &client,
        "select * from `claude_code_cost_usage_USD_total` order by model desc;",
        expected,
    )
    .await;

    // A metric-engine logical table stores its rows in the shared physical
    // table, so reading them back from SST files goes through a different
    // column mapping than the memtable read does.
    flush_table(&client, "claude_code_cost_usage_USD_total").await;
    validate_data(
        "otlp_metrics_all_select_after_flush",
        &client,
        "select * from `claude_code_cost_usage_USD_total` order by model desc;",
        expected,
    )
    .await;

    // The synthesized resource descriptor: a plain mito info table keyed by
    // the raw OTel attribute keys (service.name is the only allowlisted
    // resource attribute in this payload), independent of the promote/ignore
    // headers. The timestamp is the newest data-point time.
    validate_data(
        "otlp_metrics_resource_info",
        &client,
        "select job, \"service.name\", greptime_value, greptime_timestamp from greptime_otel_resource_info;",
        "[[\"claude-code\",\"claude-code\",1.0,1753780559836]]",
    )
    .await;
    // All four ownership markers must land on auto-create: the descriptor
    // write path refuses tables that miss any of them, so a missing stamp
    // here would silently stop every follow-up descriptor write.
    validate_data(
        "otlp_metrics_resource_info_options",
        &client,
        "select count(*) from information_schema.tables where table_name = 'greptime_otel_resource_info' \
         and engine = 'mito' \
         and create_options like '%greptime.semantic.metric.type=info%' \
         and create_options like '%greptime.semantic.metric.metadata_quality=declared%' \
         and create_options like '%greptime.semantic.signal_type=metric%' \
         and create_options like '%greptime.semantic.source=opentelemetry%';",
        "[[1]]",
    )
    .await;

    // drop table
    let res = client
        .get("/v1/sql?sql=drop table `claude_code_cost_usage_USD_total`;")
        .send()
        .await;
    assert_eq!(res.status(), StatusCode::OK);
    let res = client
        .get("/v1/sql?sql=drop table claude_code_token_usage_tokens_total;")
        .send()
        .await;
    assert_eq!(res.status(), StatusCode::OK);
    let res = client
        .get("/v1/sql?sql=drop table greptime_otel_resource_info;")
        .send()
        .await;
    assert_eq!(res.status(), StatusCode::OK);

    // write metrics data
    // with scope attrs
    let res = send_req(
        &client,
        vec![
            (
                HeaderName::from_static("content-type"),
                HeaderValue::from_static("application/x-protobuf"),
            ),
            (
                HeaderName::from_static("x-greptime-otlp-metric-promote-resource-attrs"),
                HeaderValue::from_static("os.type;os.version"),
            ),
        ],
        "/v1/otlp/v1/metrics",
        body.clone(),
        false,
    )
    .await;
    assert_eq!(StatusCode::OK, res.status());

    // CREATE TABLE IF NOT EXISTS "claude_code_cost_usage_USD_total" (
    //     "greptime_timestamp" TIMESTAMP(3) NOT NULL,
    //     "greptime_value" DOUBLE NULL,
    //     "job" STRING NULL,
    //     "model" STRING NULL,
    //     "os_type" STRING NULL,
    //     "os_version" STRING NULL,
    //     "otlp_aggregation_temporality" STRING NULL,
    //     "service_name" STRING NULL,
    //     "service_version" STRING NULL,
    //     "session_id" STRING NULL,
    //     "terminal_type" STRING NULL,
    //     "user_id" STRING NULL,
    //     TIME INDEX ("greptime_timestamp"),
    //     PRIMARY KEY ("job", "model", "os_type", "os_version", "otlp_aggregation_temporality", "service_name", "service_version", "session_id", "terminal_type", "user_id")
    //     )
    //   ENGINE=metric
    //   WITH(
    //     'comment' = 'Created on insertion',
    //     on_physical_table = 'greptime_physical_table',
    //     otlp_metric_compat = 'prom'
    //   )
    let expected = "[[\"claude_code_cost_usage_USD_total\",\"CREATE TABLE IF NOT EXISTS \\\"claude_code_cost_usage_USD_total\\\" (\\n  \\\"greptime_timestamp\\\" TIMESTAMP(3) NOT NULL,\\n  \\\"greptime_value\\\" DOUBLE NULL,\\n  \\\"job\\\" STRING NULL,\\n  \\\"model\\\" STRING NULL,\\n  \\\"os_type\\\" STRING NULL,\\n  \\\"os_version\\\" STRING NULL,\\n  \\\"otlp_aggregation_temporality\\\" STRING NULL,\\n  \\\"service_name\\\" STRING NULL,\\n  \\\"service_version\\\" STRING NULL,\\n  \\\"session_id\\\" STRING NULL,\\n  \\\"terminal_type\\\" STRING NULL,\\n  \\\"user_id\\\" STRING NULL,\\n  TIME INDEX (\\\"greptime_timestamp\\\"),\\n  PRIMARY KEY (\\\"job\\\", \\\"model\\\", \\\"os_type\\\", \\\"os_version\\\", \\\"otlp_aggregation_temporality\\\", \\\"service_name\\\", \\\"service_version\\\", \\\"session_id\\\", \\\"terminal_type\\\", \\\"user_id\\\")\\n)\\n\\nENGINE=metric\\nWITH(\\n  'comment' = 'Created on insertion',\\n  'greptime.semantic.metric.metadata_quality' = 'declared',\\n  'greptime.semantic.metric.original_name' = 'claude_code.cost.usage',\\n  'greptime.semantic.metric.temporality' = 'delta',\\n  'greptime.semantic.metric.type' = 'counter',\\n  'greptime.semantic.metric.unit' = 'USD',\\n  'greptime.semantic.signal_type' = 'metric',\\n  'greptime.semantic.source' = 'opentelemetry',\\n  on_physical_table = 'greptime_physical_table',\\n  otlp_metric_compat = 'prom'\\n)\"]]";
    validate_data(
        "otlp_metrics_show_create_table",
        &client,
        "show create table `claude_code_cost_usage_USD_total`;",
        expected,
    )
    .await;

    // select metrics data
    let expected = "[[1753780559836,2.244618,\"claude-code\",\"claude-sonnet-4-20250514\",\"darwin\",\"25.0.0\",\"delta\",\"claude-code\",\"1.0.62\",\"736525A3-F5D4-496B-933E-827AF23A5B97\",\"ghostty\",\"6DA02FD9-B5C5-4E61-9355-9FE8EC9A0CF4\"],[1753780559836,0.0052544,\"claude-code\",\"claude-3-5-haiku-20241022\",\"darwin\",\"25.0.0\",\"delta\",\"claude-code\",\"1.0.62\",\"736525A3-F5D4-496B-933E-827AF23A5B97\",\"ghostty\",\"6DA02FD9-B5C5-4E61-9355-9FE8EC9A0CF4\"]]";
    validate_data(
        "otlp_metrics_select",
        &client,
        "select * from `claude_code_cost_usage_USD_total` order by model desc;",
        expected,
    )
    .await;

    // drop table
    let res = client
        .get("/v1/sql?sql=drop table `claude_code_cost_usage_USD_total`;")
        .send()
        .await;
    assert_eq!(res.status(), StatusCode::OK);
    let res = client
        .get("/v1/sql?sql=drop table claude_code_token_usage_tokens_total;")
        .send()
        .await;
    assert_eq!(res.status(), StatusCode::OK);

    // write metrics data
    let res = send_req(
        &client,
        vec![(
            HeaderName::from_static("content-type"),
            HeaderValue::from_static("application/x-protobuf"),
        )],
        "/v1/otlp/v1/metrics",
        body.clone(),
        false,
    )
    .await;
    assert_eq!(StatusCode::OK, res.status());

    // CREATE TABLE IF NOT EXISTS "claude_code_cost_usage_USD_total" (
    //     "greptime_timestamp" TIMESTAMP(3) NOT NULL,
    //     "greptime_value" DOUBLE NULL,
    //     "job" STRING NULL,
    //     "model" STRING NULL,
    //     "otlp_aggregation_temporality" STRING NULL,
    //     "service_name" STRING NULL,
    //     "service_version" STRING NULL,
    //     "session_id" STRING NULL,
    //     "terminal_type" STRING NULL,
    //     "user_id" STRING NULL,
    //     TIME INDEX ("greptime_timestamp"),
    //     PRIMARY KEY ("job", "model", "otlp_aggregation_temporality", "service_name", "service_version", "session_id", "terminal_type", "user_id")
    //     )
    //   ENGINE=metric
    //   WITH(
    //    'comment' = 'Created on insertion',
    //     on_physical_table = 'greptime_physical_table',
    //     otlp_metric_compat = 'prom'
    //   )
    let expected = "[[\"claude_code_cost_usage_USD_total\",\"CREATE TABLE IF NOT EXISTS \\\"claude_code_cost_usage_USD_total\\\" (\\n  \\\"greptime_timestamp\\\" TIMESTAMP(3) NOT NULL,\\n  \\\"greptime_value\\\" DOUBLE NULL,\\n  \\\"job\\\" STRING NULL,\\n  \\\"model\\\" STRING NULL,\\n  \\\"otlp_aggregation_temporality\\\" STRING NULL,\\n  \\\"service_name\\\" STRING NULL,\\n  \\\"service_version\\\" STRING NULL,\\n  \\\"session_id\\\" STRING NULL,\\n  \\\"terminal_type\\\" STRING NULL,\\n  \\\"user_id\\\" STRING NULL,\\n  TIME INDEX (\\\"greptime_timestamp\\\"),\\n  PRIMARY KEY (\\\"job\\\", \\\"model\\\", \\\"otlp_aggregation_temporality\\\", \\\"service_name\\\", \\\"service_version\\\", \\\"session_id\\\", \\\"terminal_type\\\", \\\"user_id\\\")\\n)\\n\\nENGINE=metric\\nWITH(\\n  'comment' = 'Created on insertion',\\n  'greptime.semantic.metric.metadata_quality' = 'declared',\\n  'greptime.semantic.metric.original_name' = 'claude_code.cost.usage',\\n  'greptime.semantic.metric.temporality' = 'delta',\\n  'greptime.semantic.metric.type' = 'counter',\\n  'greptime.semantic.metric.unit' = 'USD',\\n  'greptime.semantic.signal_type' = 'metric',\\n  'greptime.semantic.source' = 'opentelemetry',\\n  on_physical_table = 'greptime_physical_table',\\n  otlp_metric_compat = 'prom'\\n)\"]]";
    validate_data(
        "otlp_metrics_show_create_table_none",
        &client,
        "show create table `claude_code_cost_usage_USD_total`;",
        expected,
    )
    .await;

    // select metrics data
    let expected = "[[1753780559836,2.244618,\"claude-code\",\"claude-sonnet-4-20250514\",\"delta\",\"claude-code\",\"1.0.62\",\"736525A3-F5D4-496B-933E-827AF23A5B97\",\"ghostty\",\"6DA02FD9-B5C5-4E61-9355-9FE8EC9A0CF4\"],[1753780559836,0.0052544,\"claude-code\",\"claude-3-5-haiku-20241022\",\"delta\",\"claude-code\",\"1.0.62\",\"736525A3-F5D4-496B-933E-827AF23A5B97\",\"ghostty\",\"6DA02FD9-B5C5-4E61-9355-9FE8EC9A0CF4\"]]";
    validate_data(
        "otlp_metrics_select_none",
        &client,
        "select * from `claude_code_cost_usage_USD_total` order by model desc;",
        expected,
    )
    .await;

    // the descriptor was auto-created again after the earlier drop
    validate_data(
        "otlp_metrics_resource_info_recreated",
        &client,
        "select count(*) from information_schema.tables \
         where table_name = 'greptime_otel_resource_info' and engine = 'mito';",
        "[[1]]",
    )
    .await;

    // drop table
    let res = client
        .get("/v1/sql?sql=drop table `claude_code_cost_usage_USD_total`;")
        .send()
        .await;
    assert_eq!(res.status(), StatusCode::OK);
    let res = client
        .get("/v1/sql?sql=drop table claude_code_token_usage_tokens_total;")
        .send()
        .await;
    assert_eq!(res.status(), StatusCode::OK);
    let res = client
        .get("/v1/sql?sql=drop table greptime_otel_resource_info;")
        .send()
        .await;
    assert_eq!(res.status(), StatusCode::OK);

    // job composition end-to-end: service.namespace folds into "<ns>/<name>"
    // on both the descriptor and the metric tables
    let content = r#"
{"resourceMetrics":[{"resource":{"attributes":[{"key":"service.name","value":{"stringValue":"api"}},{"key":"service.namespace","value":{"stringValue":"shop"}},{"key":"host.id","value":{"stringValue":"h-1"}}]},"scopeMetrics":[{"scope":{"name":"s"},"metrics":[{"name":"ns_gauge","gauge":{"dataPoints":[{"timeUnixNano":"1753780559836000000","asDouble":1.0}]}}]}]}]}
    "#;
    let req: ExportMetricsServiceRequest = serde_json::from_str(content).unwrap();
    let res = send_req(
        &client,
        vec![(
            HeaderName::from_static("content-type"),
            HeaderValue::from_static("application/x-protobuf"),
        )],
        "/v1/otlp/v1/metrics",
        req.encode_to_vec(),
        false,
    )
    .await;
    assert_eq!(StatusCode::OK, res.status());
    validate_data(
        "otlp_metrics_namespace_job_descriptor",
        &client,
        "select job, \"service.name\", \"service.namespace\", \"host.id\" from greptime_otel_resource_info;",
        "[[\"shop/api\",\"api\",\"shop\",\"h-1\"]]",
    )
    .await;
    validate_data(
        "otlp_metrics_namespace_job_metric_table",
        &client,
        "select job from ns_gauge;",
        "[[\"shop/api\"]]",
    )
    .await;

    let content = r#"
{"resourceMetrics":[{"scopeMetrics":[{"metrics":[{"name":"http.stale.sum","sum":{"dataPoints":[{"timeUnixNano":"1753780559836000000","flags":1,"asDouble":99.0}],"aggregationTemporality":1,"isMonotonic":true}},{"name":"http.stale.histogram","histogram":{"dataPoints":[{"timeUnixNano":"1753780559835000000","count":"3","sum":4.0,"bucketCounts":["1","1","1"],"explicitBounds":[1.0,2.0]},{"timeUnixNano":"1753780559836000000","flags":1,"count":"99","sum":99.0,"bucketCounts":["99"],"explicitBounds":[1.0,2.0]}],"aggregationTemporality":1}}]}]}]}
    "#;
    let req: ExportMetricsServiceRequest = serde_json::from_str(content).unwrap();
    let res = send_req(
        &client,
        vec![(
            HeaderName::from_static("content-type"),
            HeaderValue::from_static("application/x-protobuf"),
        )],
        "/v1/otlp/v1/metrics",
        req.encode_to_vec(),
        false,
    )
    .await;
    assert_eq!(StatusCode::OK, res.status());
    let body = ExportMetricsServiceResponse::decode(res.bytes().await).unwrap();
    assert!(body.partial_success.is_none());
    validate_data(
        "otlp_http_stale_sum_identity",
        &client,
        "select otlp_aggregation_temporality, count(*) from http_stale_sum_total \
         group by otlp_aggregation_temporality;",
        "[[\"delta\",1]]",
    )
    .await;
    for (table, expected) in [
        ("http_stale_histogram_bucket", "[[\"delta\",6]]"),
        ("http_stale_histogram_sum", "[[\"delta\",2]]"),
        ("http_stale_histogram_count", "[[\"delta\",2]]"),
    ] {
        validate_data(
            "otlp_http_stale_histogram_identity",
            &client,
            &format!(
                "select otlp_aggregation_temporality, count(*) from {table} \
                 group by otlp_aggregation_temporality;"
            ),
            expected,
        )
        .await;
    }

    let content = r#"
{"resourceMetrics":[{"scopeMetrics":[{"metrics":[{"name":"reserved_label_gauge","gauge":{"dataPoints":[{"timeUnixNano":"1753780559836000000","asDouble":1.0,"attributes":[{"key":"otlp_aggregation_temporality","value":{"stringValue":"user"}}]}]}}]}]}]}
    "#;
    let req: ExportMetricsServiceRequest = serde_json::from_str(content).unwrap();
    let res = send_req(
        &client,
        vec![(
            HeaderName::from_static("content-type"),
            HeaderValue::from_static("application/x-protobuf"),
        )],
        "/v1/otlp/v1/metrics",
        req.encode_to_vec(),
        false,
    )
    .await;
    assert_eq!(StatusCode::BAD_REQUEST, res.status());
    let status = GoogleRpcStatus::decode(res.bytes().await.as_ref()).unwrap();
    assert_eq!(tonic::Code::InvalidArgument as i32, status.code);
    assert!(status.message.contains("reserved label"));
    validate_data(
        "otlp_metrics_reserved_label_stores_nothing",
        &client,
        "select count(*) from information_schema.tables where table_name = 'reserved_label_gauge';",
        "[[0]]",
    )
    .await;

    let content = r#"
{"resourceMetrics":[{"scopeMetrics":[{"metrics":[{"name":"malformed_delta_histogram","histogram":{"dataPoints":[{"timeUnixNano":"1753780559836000000","count":"1","sum":1.0,"bucketCounts":["1"],"explicitBounds":[1.0,2.0]}],"aggregationTemporality":1}}]}]}]}
    "#;
    let req: ExportMetricsServiceRequest = serde_json::from_str(content).unwrap();
    let res = send_req(
        &client,
        vec![(
            HeaderName::from_static("content-type"),
            HeaderValue::from_static("application/x-protobuf"),
        )],
        "/v1/otlp/v1/metrics",
        req.encode_to_vec(),
        false,
    )
    .await;
    assert_eq!(StatusCode::BAD_REQUEST, res.status());
    let status = GoogleRpcStatus::decode(res.bytes().await.as_ref()).unwrap();
    assert_eq!(tonic::Code::InvalidArgument as i32, status.code);
    assert!(status.message.contains("bucket_counts length"));
    validate_data(
        "otlp_metrics_malformed_delta_histogram_stores_nothing",
        &client,
        "select count(*) from information_schema.tables where table_name in \
         ('malformed_delta_histogram_bucket', 'malformed_delta_histogram_sum', \
          'malformed_delta_histogram_count');",
        "[[0]]",
    )
    .await;

    test_otlp_cumulative_histogram_validation(&client, false).await;

    guard.remove_all().await;
}

#[tokio::test]
async fn test_otlp_cumulative_histogram_with_exemplars() {
    let instance = tests_integration::standalone::GreptimeDbStandaloneBuilder::new(
        "cumulative_histogram_exemplars",
    )
    .with_default_store_type(StorageType::File)
    .with_otlp_store_exemplars(true)
    .build()
    .await;
    let http_server = HttpServerBuilder::new(HttpOptions::default())
        .with_sql_handler(instance.fe_instance().clone())
        .with_otlp_handler(instance.fe_instance().clone(), true)
        .with_prometheus_handler(instance.fe_instance().clone())
        .build();
    let app = http_server.build(http_server.make_app()).unwrap();
    let client = TestClient::new(app).await;
    test_otlp_cumulative_histogram_validation(&client, true).await;
    let mut guard = instance.guard;
    guard.remove_all().await;
}

async fn test_otlp_cumulative_histogram_validation(
    client: &TestClient,
    include_valid_exemplar: bool,
) {
    use opentelemetry_proto::tonic::common::v1::{AnyValue, KeyValue, any_value};
    use opentelemetry_proto::tonic::metrics::v1::{
        self as otel_metrics, AggregationTemporality, Exemplar, HistogramDataPoint, Metric,
        ResourceMetrics, ScopeMetrics, exemplar, metric,
    };

    const TS_NANOS: u64 = 1_753_780_559_000_000_000;
    const TS_SECS: i64 = 1_753_780_559;

    let series_attr = |value: &str| KeyValue {
        key: "series".to_string(),
        value: Some(AnyValue {
            value: Some(any_value::Value::StringValue(value.to_string())),
        }),
        ..Default::default()
    };
    let exemplar_point = |val: f64| Exemplar {
        time_unix_nano: TS_NANOS,
        value: Some(exemplar::Value::AsDouble(val)),
        ..Default::default()
    };
    let cumulative_request =
        |name: &str, data_points: Vec<HistogramDataPoint>| ExportMetricsServiceRequest {
            resource_metrics: vec![ResourceMetrics {
                scope_metrics: vec![ScopeMetrics {
                    metrics: vec![Metric {
                        name: name.to_string(),
                        data: Some(metric::Data::Histogram(otel_metrics::Histogram {
                            data_points,
                            aggregation_temporality: AggregationTemporality::Cumulative as i32,
                        })),
                        ..Default::default()
                    }],
                    ..Default::default()
                }],
                ..Default::default()
            }],
        };
    let send_otlp_metrics = |req: ExportMetricsServiceRequest| {
        send_req(
            client,
            vec![(
                HeaderName::from_static("content-type"),
                HeaderValue::from_static("application/x-protobuf"),
            )],
            "/v1/otlp/v1/metrics",
            req.encode_to_vec(),
            false,
        )
    };

    // All-rejected cases: reported layout mismatch and isolated count-total mismatch.
    for (name, bad_counts, expected_err) in [
        ("malformed_cum_len_hist", vec![1, 2], "bucket_counts length"),
        (
            "malformed_cum_count_hist",
            vec![1, 2, 4],
            "buckets contain 7 observations, declared count is 8",
        ),
    ] {
        let req = cumulative_request(
            name,
            vec![HistogramDataPoint {
                time_unix_nano: TS_NANOS,
                count: 8,
                sum: Some(10.0),
                explicit_bounds: vec![0.0, 1.0],
                bucket_counts: bad_counts,
                exemplars: vec![exemplar_point(0.75)],
                ..Default::default()
            }],
        );
        let res = send_otlp_metrics(req).await;
        assert_eq!(StatusCode::BAD_REQUEST, res.status(), "{name}");
        let status = GoogleRpcStatus::decode(res.bytes().await.as_ref()).unwrap();
        assert_eq!(tonic::Code::InvalidArgument as i32, status.code, "{name}");
        assert!(
            status.message.contains(expected_err),
            "{name}: {}",
            status.message
        );
        validate_data(
            name,
            client,
            &format!(
                "select count(*) from information_schema.tables where table_name in \
                 ('{name}_bucket', '{name}_sum', '{name}_count', 'greptime_physical_table_metrics_exemplar');"
            ),
            "[[0]]",
        )
        .await;
    }

    if !include_valid_exemplar {
        return;
    }

    // Mixed valid control + malformed sibling: only the valid sibling writes rows/exemplars.
    for (name, bad_counts, expected_err) in [
        (
            "mixed_cum_len_hist",
            vec![1, 2],
            "bucket_counts length 2 must equal explicit_bounds length 2 plus one",
        ),
        (
            "mixed_cum_count_hist",
            vec![1, 2, 4],
            "buckets contain 7 observations, declared count is 8",
        ),
    ] {
        let valid = HistogramDataPoint {
            attributes: vec![series_attr("valid")],
            time_unix_nano: TS_NANOS,
            count: 4,
            sum: Some(2.0),
            explicit_bounds: vec![0.0, 1.0],
            bucket_counts: vec![1, 2, 1],
            exemplars: vec![exemplar_point(0.25)],
            ..Default::default()
        };
        let malformed = HistogramDataPoint {
            attributes: vec![series_attr("malformed")],
            time_unix_nano: TS_NANOS,
            count: 8,
            sum: Some(10.0),
            explicit_bounds: vec![0.0, 1.0],
            bucket_counts: bad_counts,
            exemplars: vec![exemplar_point(0.75)],
            ..Default::default()
        };
        let res = send_otlp_metrics(cumulative_request(name, vec![valid, malformed])).await;
        assert_eq!(StatusCode::OK, res.status(), "{name}");
        let body = ExportMetricsServiceResponse::decode(res.bytes().await).unwrap();
        let partial = body
            .partial_success
            .unwrap_or_else(|| panic!("{name}: expected partial_success"));
        assert_eq!(1, partial.rejected_data_points, "{name}");
        assert_eq!(
            partial.error_message,
            format!("metric `{name}`: {expected_err}")
        );

        validate_data(
            &format!("{name}_bucket"),
            client,
            &format!("select series, le, greptime_value from {name}_bucket order by le;"),
            "[[\"valid\",\"0\",1.0],[\"valid\",\"1\",3.0],[\"valid\",\"inf\",4.0]]",
        )
        .await;
        validate_data(
            &format!("{name}_sum"),
            client,
            &format!("select series, greptime_value from {name}_sum;"),
            "[[\"valid\",2.0]]",
        )
        .await;
        validate_data(
            &format!("{name}_count"),
            client,
            &format!("select series, greptime_value from {name}_count;"),
            "[[\"valid\",4.0]]",
        )
        .await;
        validate_data(
            &format!("{name}_exemplar_count"),
            client,
            &format!(
                "select count(*) from greptime_physical_table_metrics_exemplar where greptime_metric = '{name}_bucket';"
            ),
            "[[1]]",
        )
        .await;
        validate_data(
            &format!("{name}_exemplar_join"),
            client,
            &format!(
                "select count(*) from greptime_physical_table_metrics_exemplar e \
                 join greptime_physical_table m \
                 on e.__table_id = m.__table_id \
                 and e.le = m.le and e.series = m.series \
                 where e.greptime_metric = '{name}_bucket' \
                 and m.series = 'valid' and e.le = '1' and e.greptime_value = 0.25;"
            ),
            "[[1]]",
        )
        .await;

        let prom_res = client
            .get(&format!(
                "/v1/prometheus/api/v1/query?query={}&time={TS_SECS}",
                encode(&format!("histogram_quantile(0.5,{name}_bucket)"))
            ))
            .send()
            .await;
        assert_eq!(StatusCode::OK, prom_res.status(), "{name}");
        let prom_body: Value = prom_res.json().await;
        assert_eq!(prom_body["status"], "success", "{name}: {prom_body}");
        let results = prom_body["data"]["result"].as_array().unwrap();
        assert_eq!(1, results.len(), "{name}: {prom_body}");
        assert_eq!(
            results[0]["metric"]["series"], "valid",
            "{name}: {prom_body}"
        );
        assert_eq!(results[0]["value"][1], "0.5", "{name}: {prom_body}");
    }
}

pub async fn test_otlp_exponential_histogram(store_type: StorageType) {
    use opentelemetry_proto::tonic::metrics::v1::{
        AggregationTemporality, ExponentialHistogram, ExponentialHistogramDataPoint, Metric,
        ResourceMetrics, ScopeMetrics, exponential_histogram_data_point, metric,
    };

    common_telemetry::init_default_ut_logging();
    let req = ExportMetricsServiceRequest {
        resource_metrics: vec![ResourceMetrics {
            scope_metrics: vec![ScopeMetrics {
                metrics: vec![Metric {
                    name: "otlp.exponential.latency".to_string(),
                    data: Some(metric::Data::ExponentialHistogram(ExponentialHistogram {
                        data_points: vec![
                            ExponentialHistogramDataPoint {
                                start_time_unix_nano: 1_000_000_000,
                                time_unix_nano: 3_000_000_000,
                                count: 4,
                                sum: Some(8.0),
                                scale: 0,
                                zero_count: 1,
                                positive: Some(exponential_histogram_data_point::Buckets {
                                    offset: -1,
                                    bucket_counts: vec![1, 2],
                                }),
                                ..Default::default()
                            },
                            ExponentialHistogramDataPoint {
                                start_time_unix_nano: 1_000_000_000,
                                time_unix_nano: 4_000_000_000,
                                scale: -5,
                                ..Default::default()
                            },
                        ],
                        aggregation_temporality: AggregationTemporality::Cumulative as i32,
                    })),
                    ..Default::default()
                }],
                ..Default::default()
            }],
            ..Default::default()
        }],
    };
    let body = req.encode_to_vec();
    let headers = || {
        vec![(
            HeaderName::from_static("content-type"),
            HeaderValue::from_static("application/x-protobuf"),
        )]
    };

    let standalone = tests_integration::standalone::GreptimeDbStandaloneBuilder::new(
        "test_otlp_exponential_histogram",
    )
    .with_default_store_type(store_type)
    .build()
    .await;
    let server = build_test_prom_server(standalone.fe_instance().clone(), false, None)
        .with_otlp_handler(standalone.fe_instance().clone(), true)
        .build();
    let client = TestClient::new(server.build(server.make_app()).unwrap()).await;
    let mut guard = standalone.guard;
    let res = send_req(&client, headers(), "/v1/otlp/v1/metrics", body, false).await;
    assert_eq!(StatusCode::OK, res.status());
    let response = ExportMetricsServiceResponse::decode(res.bytes().await).unwrap();
    let partial_success = response.partial_success.unwrap();
    assert_eq!(1, partial_success.rejected_data_points);
    assert_eq!(
        partial_success.error_message,
        "metric `otlp_exponential_latency`: scale -5 is unsupported; minimum supported scale is -4"
    );

    validate_data(
        "otlp_exponential_histogram_row",
        &client,
        "select greptime_timestamp, greptime_native_histogram from otlp_exponential_latency;",
        "[[3000,{\"count_f64\":null,\"count_i64\":4,\"custom_values\":[],\"negative_buckets_f64\":[],\"negative_buckets_i64\":[],\"negative_span_lengths\":[],\"negative_span_offsets\":[],\"positive_buckets_f64\":[],\"positive_buckets_i64\":[1,2],\"positive_span_lengths\":[2],\"positive_span_offsets\":[0],\"reset_hint\":0,\"schema\":0,\"start_timestamp\":1000,\"sum\":8.0,\"zero_count_f64\":null,\"zero_count_i64\":1,\"zero_threshold\":0.0}]]",
    )
    .await;
    validate_data(
        "otlp_exponential_histogram_metadata",
        &client,
        "select count(*) from information_schema.tables where table_name = 'otlp_exponential_latency' and create_options like '%greptime.semantic.metric.type=histogram%' and create_options like '%greptime.semantic.metric.temporality=cumulative%';",
        "[[1]]",
    )
    .await;

    for flushed in [false, true] {
        if flushed {
            flush_table(&client, "otlp_exponential_latency").await;
        }
        let response = post_remote_read(
            &client,
            vec![Query {
                start_timestamp_ms: 0,
                end_timestamp_ms: 4000,
                matchers: vec![LabelMatcher {
                    name: "__name__".to_string(),
                    value: "otlp_exponential_latency".to_string(),
                    r#type: 0,
                }],
                ..Default::default()
            }],
        )
        .await;
        let histogram = &response.results[0].timeseries[0].histograms[0];
        assert_eq!(histogram.timestamp, 3000);
        assert_eq!(
            histogram.count,
            Some(api::prom_store::remote::histogram::Count::CountInt(4))
        );
        assert_eq!(
            histogram.zero_count,
            Some(api::prom_store::remote::histogram::ZeroCount::ZeroCountInt(
                1
            ))
        );
        assert_eq!(histogram.positive_deltas, vec![1, 1]);
        assert_eq!(histogram.positive_spans[0].offset, 0);
        assert_eq!(histogram.reset_hint, 0);
        assert_eq!(histogram.sum, 8.0);
    }

    for query in [
        "histogram_count(otlp_exponential_latency)",
        "histogram_sum(otlp_exponential_latency)",
        "histogram_quantile(0.5,otlp_exponential_latency)",
        "histogram_count(rate(otlp_exponential_latency[5s]))",
    ] {
        let res = client
            .get(&format!(
                "/v1/prometheus/api/v1/query?query={}&time=3",
                encode(query)
            ))
            .send()
            .await;
        assert_eq!(StatusCode::OK, res.status(), "query: {query}");
        let body = res.text().await;
        assert!(body.contains("otlp_exponential_latency"), "{query}: {body}");
    }

    test_otlp_delta_exponential_queries(&client).await;
    test_otlp_invalid_metric_names(&client).await;

    guard.remove_all().await;
}

async fn test_otlp_invalid_metric_names(client: &TestClient) {
    for (name, strategy) in [
        ("!!!", "UnderscoreEscapingWithSuffixes"),
        ("bad/name", "NoTranslation"),
    ] {
        for reverse in [false, true] {
            let gauge = |name| serde_json::json!({"name":name,"gauge":{"dataPoints":[{"timeUnixNano":"60000000000","asDouble":7.0}]}});
            let mut metrics = vec![gauge(name), gauge("valid_name_sibling")];
            if reverse {
                metrics.reverse();
            }
            let request: ExportMetricsServiceRequest = serde_json::from_value(
                serde_json::json!({"resourceMetrics":[{"scopeMetrics":[{"metrics":metrics}]}]}),
            )
            .unwrap();
            let res = client
                .post("/v1/otlp/v1/metrics")
                .header("content-type", "application/x-protobuf")
                .header("x-greptime-otlp-metric-translation-strategy", strategy)
                .body(request.encode_to_vec())
                .send()
                .await;
            assert_eq!(res.status(), StatusCode::OK);
            let response = ExportMetricsServiceResponse::decode(res.bytes().await).unwrap();
            assert_eq!(response.partial_success.unwrap().rejected_data_points, 1);
        }
    }
    validate_data(
        "valid_metric_name_sibling",
        client,
        "SELECT greptime_value FROM valid_name_sibling",
        "[[7.0]]",
    )
    .await;
}

async fn test_otlp_delta_exponential_queries(client: &TestClient) {
    use opentelemetry_proto::tonic::metrics::v1::{
        AggregationTemporality, ExponentialHistogram, ExponentialHistogramDataPoint, Metric,
        ResourceMetrics, ScopeMetrics, exponential_histogram_data_point, metric,
    };
    let request =
        |name: &str, samples: &[(u64, u64, u64)], temporality| ExportMetricsServiceRequest {
            resource_metrics: vec![ResourceMetrics {
                scope_metrics: vec![ScopeMetrics {
                    metrics: vec![Metric {
                        name: name.into(),
                        data: Some(metric::Data::ExponentialHistogram(ExponentialHistogram {
                            aggregation_temporality: temporality as i32,
                            data_points: samples
                                .iter()
                                .map(|&(start, end, count)| ExponentialHistogramDataPoint {
                                    start_time_unix_nano: start * 1_000_000_000,
                                    time_unix_nano: end * 1_000_000_000,
                                    count,
                                    sum: Some(count as f64 * 1.5),
                                    zero_threshold: 0.001,
                                    positive: Some(exponential_histogram_data_point::Buckets {
                                        offset: 0,
                                        bucket_counts: vec![count],
                                    }),
                                    ..Default::default()
                                })
                                .collect(),
                        })),
                        ..Default::default()
                    }],
                    ..Default::default()
                }],
                ..Default::default()
            }],
        };
    for (name, samples) in [
        (
            "delta_interval",
            vec![(0, 60, 10), (60, 120, 20), (120, 180, 15)],
        ),
        ("delta_crossing", vec![(90, 150, 12)]),
        ("delta_left", vec![(60, 120, 10)]),
        ("delta_gap", vec![(120, 180, 10), (240, 300, 20)]),
    ] {
        let res = client
            .post("/v1/otlp/v1/metrics")
            .header("content-type", "application/x-protobuf")
            .body(request(name, &samples, AggregationTemporality::Delta).encode_to_vec())
            .send()
            .await;
        assert_eq!(res.status(), StatusCode::OK);
        assert!(
            ExportMetricsServiceResponse::decode(res.bytes().await)
                .unwrap()
                .partial_success
                .is_none()
        );
    }
    for flushed in [false, true] {
        if flushed {
            for name in [
                "delta_interval",
                "delta_crossing",
                "delta_left",
                "delta_gap",
            ] {
                flush_table(client, name).await;
            }
        }
        for (expression, time, expected) in [
            (
                "histogram_count(sum_over_time(delta_interval[3m]))",
                180,
                Some(45.0),
            ),
            (
                "histogram_sum(sum_over_time(delta_interval[3m]))",
                180,
                Some(67.5),
            ),
            (
                "histogram_count(sum_over_time(delta_interval[3m]) / 180)",
                180,
                Some(0.25),
            ),
            (
                "histogram_sum(sum_over_time(delta_interval[3m]) / 180)",
                180,
                Some(0.375),
            ),
            (
                "histogram_fraction(1, 2, sum_over_time(delta_interval[3m]))",
                180,
                Some(1.0),
            ),
            (
                "histogram_count(sum_over_time(delta_crossing[3m]))",
                300,
                Some(12.0),
            ),
            (
                "histogram_count(sum_over_time(delta_gap[3m]))",
                300,
                Some(30.0),
            ),
            ("sum_over_time(delta_left[3m])", 300, None),
            ("sum_over_time(delta_interval[3m])", 500, None),
        ] {
            let res = client
                .get(&format!(
                    "/v1/prometheus/api/v1/query?query={}&time={time}",
                    encode(expression)
                ))
                .send()
                .await;
            assert_eq!(res.status(), StatusCode::OK, "{expression}");
            let body: serde_json::Value = res.json().await;
            let results = body["data"]["result"].as_array().unwrap();
            if let Some(expected) = expected {
                assert_eq!(results.len(), 1, "{expression}: {body}");
                let value = body["data"]["result"][0]["value"][1]
                    .as_str()
                    .unwrap()
                    .parse::<f64>()
                    .unwrap();
                assert!((value - expected).abs() < 1e-12, "{expression}: {body}");
            } else {
                assert!(results.is_empty(), "{expression}: {body}");
            }
        }
    }
    let metadata: serde_json::Value = client
        .get("/v1/prometheus/api/v1/metadata?metric=delta_interval")
        .send()
        .await
        .json()
        .await;
    assert_eq!(
        metadata["data"]["delta_interval"][0]["type"], "unknown",
        "{metadata}"
    );
    // Both creation orders keep cumulative and delta identities distinct.
    let mut mixed = request(
        "mixed_created",
        &[(0, 60, 10)],
        AggregationTemporality::Cumulative,
    );
    mixed.resource_metrics.extend(
        request(
            "mixed_created",
            &[(0, 60, 20)],
            AggregationTemporality::Delta,
        )
        .resource_metrics,
    );
    let response = client
        .post("/v1/otlp/v1/metrics")
        .header("content-type", "application/x-protobuf")
        .body(mixed.encode_to_vec())
        .send()
        .await;
    assert_eq!(response.status(), StatusCode::OK);
    let metadata: serde_json::Value = client
        .get("/v1/prometheus/api/v1/metadata?metric=mixed_created")
        .send()
        .await
        .json()
        .await;
    assert_eq!(
        metadata["data"]["mixed_created"][0]["type"], "unknown",
        "{metadata}"
    );
    for (name, first, second) in [
        (
            "delta_first",
            AggregationTemporality::Delta,
            AggregationTemporality::Cumulative,
        ),
        (
            "cumulative_first",
            AggregationTemporality::Cumulative,
            AggregationTemporality::Delta,
        ),
    ] {
        for temporality in [first, second] {
            let res = client
                .post("/v1/otlp/v1/metrics")
                .header("content-type", "application/x-protobuf")
                .body(request(name, &[(0, 60, 10)], temporality).encode_to_vec())
                .send()
                .await;
            assert_eq!(res.status(), StatusCode::OK);
        }
        for flushed in [false, true] {
            if flushed {
                flush_table(client, name).await;
            }
            validate_data(
                "delta_identity",
                client,
                &format!("SELECT COUNT(*) FROM {name}"),
                "[[2]]",
            )
            .await;
        }
    }
}

pub async fn test_otlp_metric_translation_strategies(store_type: StorageType) {
    common_telemetry::init_default_ut_logging();
    let (app, mut guard) =
        setup_test_http_app_with_frontend(store_type, "test_otlp_metric_translation_strategies")
            .await;

    let content = r#"
{"resourceMetrics":[{"resource":{"attributes":[{"key":"service.name","value":{"stringValue":"strategy-service"}},{"key":"resource.attr","value":{"stringValue":"resource-a"}}]},"scopeMetrics":[{"scope":{"name":"test.scope","version":"1.0.0","attributes":[{"key":"scope.attr","value":{"stringValue":"scope-a"}}]},"schemaUrl":"https://example.com/schema","metrics":[{"name":"otel.strategy.duration","description":"strategy test metric","unit":"ms","sum":{"dataPoints":[{"attributes":[{"key":"data.point.label","value":{"stringValue":"duration-a"}}],"startTimeUnixNano":"1000000","timeUnixNano":"2000000","asDouble":42.0}],"aggregationTemporality":2,"isMonotonic":true}}]}]}]}
    "#;

    let req: ExportMetricsServiceRequest = serde_json::from_str(content).unwrap();
    let body = req.encode_to_vec();
    let client = TestClient::new(app).await;

    let res = send_req(
        &client,
        vec![
            (
                HeaderName::from_static("content-type"),
                HeaderValue::from_static("application/x-protobuf"),
            ),
            (
                HeaderName::from_static("x-greptime-otlp-metric-translation-strategy"),
                HeaderValue::from_static("NoTranslation"),
            ),
            (
                HeaderName::from_static("x-greptime-otlp-metric-promote-scope-attrs"),
                HeaderValue::from_static("true"),
            ),
            (
                HeaderName::from_static("x-greptime-otlp-metric-promote-all-resource-attrs"),
                HeaderValue::from_static("true"),
            ),
        ],
        "/v1/otlp/v1/metrics",
        body.clone(),
        false,
    )
    .await;
    assert_eq!(StatusCode::OK, res.status());

    let expected = "[[\"otel.strategy.duration\"]]";
    validate_data(
        "otlp_metric_translation_strategy_tables",
        &client,
        "select table_name from information_schema.tables where table_schema = 'public' and table_name = 'otel.strategy.duration';",
        expected,
    )
    .await;

    let expected = "[[42.0,\"duration-a\",\"scope-a\",\"resource-a\",\"strategy-service\"]]";
    validate_data(
        "otlp_metric_translation_strategy_ingestion",
        &client,
        "select greptime_value, \"data.point.label\", \"otel_scope_scope.attr\", \"resource.attr\", job from \"otel.strategy.duration\";",
        expected,
    )
    .await;

    // the descriptor's columns are the fixed raw keys regardless of the
    // translation strategy, and only allowlisted attributes are projected
    validate_data(
        "otlp_metric_translation_strategy_resource_info",
        &client,
        "select job, \"service.name\" from greptime_otel_resource_info;",
        "[[\"strategy-service\",\"strategy-service\"]]",
    )
    .await;
    validate_data(
        "otlp_metric_translation_strategy_resource_info_allowlist",
        &client,
        "select count(*) from information_schema.columns \
         where table_name = 'greptime_otel_resource_info' and column_name = 'resource.attr';",
        "[[0]]",
    )
    .await;

    let res = send_req(
        &client,
        vec![
            (
                HeaderName::from_static("content-type"),
                HeaderValue::from_static("application/x-protobuf"),
            ),
            (
                HeaderName::from_static("x-greptime-otlp-metric-translation-strategy"),
                HeaderValue::from_static("no_translation"),
            ),
        ],
        "/v1/otlp/v1/metrics",
        body,
        false,
    )
    .await;
    assert_eq!(StatusCode::BAD_REQUEST, res.status());

    guard.remove_all().await;
}

pub async fn test_otlp_metrics_resource_info_conflicts(store_type: StorageType) {
    common_telemetry::init_default_ut_logging();
    let (app, mut guard) =
        setup_test_http_app_with_frontend(store_type, "test_otlp_metrics_resource_info_conflicts")
            .await;
    let client = TestClient::new(app).await;

    let content_type = || {
        (
            HeaderName::from_static("content-type"),
            HeaderValue::from_static("application/x-protobuf"),
        )
    };

    // A metric named like the descriptor wins the table name: it goes through
    // the normal metric-engine path and no descriptor is synthesized.
    let content = r#"
{"resourceMetrics":[{"resource":{"attributes":[{"key":"service.name","value":{"stringValue":"api"}},{"key":"host.id","value":{"stringValue":"h-1"}}]},"scopeMetrics":[{"scope":{"name":"s"},"metrics":[{"name":"greptime_otel_resource_info","gauge":{"dataPoints":[{"timeUnixNano":"1753780559836000000","asDouble":1.0}]}}]}]}]}
    "#;
    let req: ExportMetricsServiceRequest = serde_json::from_str(content).unwrap();
    let res = send_req(
        &client,
        vec![content_type()],
        "/v1/otlp/v1/metrics",
        req.encode_to_vec(),
        false,
    )
    .await;
    assert_eq!(StatusCode::OK, res.status());
    let body = ExportMetricsServiceResponse::decode(res.bytes().await).unwrap();
    assert!(body.partial_success.is_none());
    validate_data(
        "otlp_metrics_name_collision_engine",
        &client,
        "select count(*) from information_schema.tables \
         where table_name = 'greptime_otel_resource_info' and engine = 'metric';",
        "[[1]]",
    )
    .await;
    let res = execute_sql(&client, "drop table greptime_otel_resource_info;").await;
    assert_eq!(res.status(), StatusCode::OK);

    // A pre-existing table with an incompatible schema fails the descriptor
    // write, which degrades to an OTLP partial-success warning while the
    // metric data itself is accepted.
    let res = execute_sql(
        &client,
        "create table greptime_otel_resource_info (ts timestamp time index, job double, greptime_value double);",
    )
    .await;
    assert_eq!(res.status(), StatusCode::OK);

    let content = r#"
{"resourceMetrics":[{"resource":{"attributes":[{"key":"service.name","value":{"stringValue":"api"}}]},"scopeMetrics":[{"scope":{"name":"s"},"metrics":[{"name":"conflict_gauge","gauge":{"dataPoints":[{"timeUnixNano":"1753780559836000000","asDouble":7.0}]}}]}]}]}
    "#;
    let req: ExportMetricsServiceRequest = serde_json::from_str(content).unwrap();
    let res = send_req(
        &client,
        vec![content_type()],
        "/v1/otlp/v1/metrics",
        req.encode_to_vec(),
        false,
    )
    .await;
    assert_eq!(StatusCode::OK, res.status());
    let body = ExportMetricsServiceResponse::decode(res.bytes().await).unwrap();
    let partial_success = body.partial_success.as_ref().unwrap();
    assert_eq!(partial_success.rejected_data_points, 0);
    assert!(
        partial_success
            .error_message
            .contains("greptime_otel_resource_info"),
        "unexpected warning: {}",
        partial_success.error_message
    );
    validate_data(
        "otlp_metrics_conflict_main_data_accepted",
        &client,
        "select greptime_value from conflict_gauge;",
        "[[7.0]]",
    )
    .await;

    // The descriptor is auto-created again once the conflicting table is
    // gone, and a follow-up write into it does not degrade.
    let res = execute_sql(&client, "drop table greptime_otel_resource_info;").await;
    assert_eq!(res.status(), StatusCode::OK);
    for round in 0..2 {
        let req: ExportMetricsServiceRequest = serde_json::from_str(content).unwrap();
        let res = send_req(
            &client,
            vec![content_type()],
            "/v1/otlp/v1/metrics",
            req.encode_to_vec(),
            false,
        )
        .await;
        assert_eq!(StatusCode::OK, res.status());
        let body = ExportMetricsServiceResponse::decode(res.bytes().await).unwrap();
        assert!(
            body.partial_success.is_none(),
            "round {round} unexpectedly degraded: {:?}",
            body.partial_success
        );
    }
    validate_data(
        "otlp_metrics_owned_descriptor_keeps_accepting",
        &client,
        "select count(*) from greptime_otel_resource_info;",
        "[[1]]",
    )
    .await;

    guard.remove_all().await;
}

#[apply(both_deployment_cases)]
async fn test_otlp_traces_skip_wal(distributed: bool) {
    let mut cases = Vec::new();
    let traces = make_trace_v1_request(
        "wal-test",
        vec![json!({
            "traceId":"0102030405060708090a0b0c0d0e0f10",
            "spanId":"0102030405060708", "name":"wal test",
            "startTimeUnixNano":"1700000000000000000",
            "endTimeUnixNano":"1700000001000000000"
        })],
    );
    let mut traces_case = HttpWalCase::new(
        "OTLP traces",
        "/v1/otlp/v1/traces",
        "application/x-protobuf",
        traces.encode_to_vec(),
    );
    traces_case
        .headers
        .push(("x-greptime-pipeline-name", "greptime_trace_v0"));
    cases.push(traces_case);
    let mut traces_v1 = HttpWalCase::new(
        "OTLP traces v1",
        "/v1/otlp/v1/traces",
        "application/x-protobuf",
        traces.encode_to_vec(),
    );
    traces_v1.headers = vec![
        ("x-greptime-pipeline-name", "greptime_trace_v1"),
        ("x-greptime-trace-table-name", "wal_traces_v1"),
    ];
    cases.push(traces_v1);
    check_http_skip_wal("otlp_traces", &cases, distributed).await;
}

pub async fn test_otlp_traces_v0(store_type: StorageType) {
    // init
    common_telemetry::init_default_ut_logging();
    let (app, mut guard) = setup_test_http_app_with_frontend(store_type, "test_otlp_traces").await;

    let content = r#"
{"resourceSpans":[{"resource":{"attributes":[{"key":"service.name","value":{"stringValue":"telemetrygen"}}],"droppedAttributesCount":0},"scopeSpans":[{"scope":{"name":"telemetrygen","version":"","attributes":[],"droppedAttributesCount":0},"spans":[{"traceId":"c05d7a4ec8e1f231f02ed6e8da8655b4","spanId":"9630f2916e2f7909","traceState":"","parentSpanId":"d24f921c75f68e23","flags":256,"name":"okey-dokey-0","kind":2,"startTimeUnixNano":"1736480942444376000","endTimeUnixNano":"1736480942444499000","attributes":[{"key":"net.peer.ip","value":{"stringValue":"1.2.3.4"}},{"key":"peer.service","value":{"stringValue":"telemetrygen-client"}}],"droppedAttributesCount":0,"events":[],"droppedEventsCount":0,"links":[],"droppedLinksCount":0,"status":{"message":"","code":0}},{"traceId":"c05d7a4ec8e1f231f02ed6e8da8655b4","spanId":"d24f921c75f68e23","traceState":"","parentSpanId":"","flags":256,"name":"lets-go","kind":3,"startTimeUnixNano":"1736480942444376000","endTimeUnixNano":"1736480942444499000","attributes":[{"key":"net.peer.ip","value":{"stringValue":"1.2.3.4"}},{"key":"peer.service","value":{"stringValue":"telemetrygen-server"}}],"droppedAttributesCount":0,"events":[],"droppedEventsCount":0,"links":[],"droppedLinksCount":0,"status":{"message":"","code":0}},{"traceId":"cc9e0991a2e63d274984bd44ee669203","spanId":"8f847259b0f6e1ab","traceState":"","parentSpanId":"eba7be77e3558179","flags":256,"name":"okey-dokey-0","kind":2,"startTimeUnixNano":"1736480942444589000","endTimeUnixNano":"1736480942444712000","attributes":[{"key":"net.peer.ip","value":{"stringValue":"1.2.3.4"}},{"key":"peer.service","value":{"stringValue":"telemetrygen-client"}}],"droppedAttributesCount":0,"events":[],"droppedEventsCount":0,"links":[],"droppedLinksCount":0,"status":{"message":"","code":0}},{"traceId":"cc9e0991a2e63d274984bd44ee669203","spanId":"eba7be77e3558179","traceState":"","parentSpanId":"","flags":256,"name":"lets-go","kind":3,"startTimeUnixNano":"1736480942444589000","endTimeUnixNano":"1736480942444712000","attributes":[{"key":"net.peer.ip","value":{"stringValue":"1.2.3.4"}},{"key":"peer.service","value":{"stringValue":"telemetrygen-server"}}],"droppedAttributesCount":0,"events":[],"droppedEventsCount":0,"links":[],"droppedLinksCount":0,"status":{"message":"","code":0}}],"schemaUrl":""}],"schemaUrl":"https://opentelemetry.io/schemas/1.4.0"}]}
"#;

    let req: ExportTraceServiceRequest = serde_json::from_str(content).unwrap();
    let body = req.encode_to_vec();

    // handshake
    let client = TestClient::new(app).await;

    // write traces data
    let res = send_req(
        &client,
        vec![
            (
                HeaderName::from_static("content-type"),
                HeaderValue::from_static("application/x-protobuf"),
            ),
            (
                HeaderName::from_static("x-greptime-pipeline-name"),
                HeaderValue::from_static("greptime_trace_v0"),
            ),
        ],
        "/v1/otlp/v1/traces",
        body.clone(),
        false,
    )
    .await;
    assert_eq!(StatusCode::OK, res.status());

    let expected = r#"[["telemetrygen"]]"#;
    validate_data(
        "otlp_traces",
        &client,
        &format!(
            "select service_name from {};",
            trace_services_table_name(TRACE_TABLE_NAME)
        ),
        expected,
    )
    .await;

    // Validate operations table
    let expected = r#"[["telemetrygen","SPAN_KIND_CLIENT","lets-go"],["telemetrygen","SPAN_KIND_SERVER","okey-dokey-0"]]"#;
    validate_data(
        "otlp_traces_operations",
        &client,
        &format!(
            "select service_name, span_kind, span_name from {} order by span_kind, span_name;",
            trace_operations_table_name(TRACE_TABLE_NAME)
        ),
        expected,
    )
    .await;

    // select traces data
    let expected = r#"[[1736480942444376000,1736480942444499000,123000,"c05d7a4ec8e1f231f02ed6e8da8655b4","d24f921c75f68e23",null,"SPAN_KIND_CLIENT","lets-go","STATUS_CODE_UNSET","","","telemetrygen",{"net.peer.ip":"1.2.3.4","peer.service":"telemetrygen-server"},[],[],"telemetrygen","",{},{"service.name":"telemetrygen"}],[1736480942444376000,1736480942444499000,123000,"c05d7a4ec8e1f231f02ed6e8da8655b4","9630f2916e2f7909","d24f921c75f68e23","SPAN_KIND_SERVER","okey-dokey-0","STATUS_CODE_UNSET","","","telemetrygen",{"net.peer.ip":"1.2.3.4","peer.service":"telemetrygen-client"},[],[],"telemetrygen","",{},{"service.name":"telemetrygen"}],[1736480942444589000,1736480942444712000,123000,"cc9e0991a2e63d274984bd44ee669203","eba7be77e3558179",null,"SPAN_KIND_CLIENT","lets-go","STATUS_CODE_UNSET","","","telemetrygen",{"net.peer.ip":"1.2.3.4","peer.service":"telemetrygen-server"},[],[],"telemetrygen","",{},{"service.name":"telemetrygen"}],[1736480942444589000,1736480942444712000,123000,"cc9e0991a2e63d274984bd44ee669203","8f847259b0f6e1ab","eba7be77e3558179","SPAN_KIND_SERVER","okey-dokey-0","STATUS_CODE_UNSET","","","telemetrygen",{"net.peer.ip":"1.2.3.4","peer.service":"telemetrygen-client"},[],[],"telemetrygen","",{},{"service.name":"telemetrygen"}]]"#;
    validate_data(
        "otlp_traces",
        &client,
        "select * from opentelemetry_traces;",
        expected,
    )
    .await;

    // The v0 data model is frozen on the unsigned `duration_nano`: pin the
    // schema so the unsigned→signed flip of the built-in models (which flips
    // only v1) cannot leak into v0 and break writes into pre-existing v0
    // tables.
    validate_data(
        "otlp_traces_v0_schema",
        &client,
        "select column_name, lower(data_type) from information_schema.columns \
         where table_name = 'opentelemetry_traces' and column_name = 'duration_nano';",
        r#"[["duration_nano","bigint unsigned"]]"#,
    )
    .await;

    // drop table
    let res = client
        .get("/v1/sql?sql=drop table opentelemetry_traces;")
        .send()
        .await;
    assert_eq!(res.status(), StatusCode::OK);

    // write traces data with gzip
    let res = send_req(
        &client,
        vec![
            (
                HeaderName::from_static("content-type"),
                HeaderValue::from_static("application/x-protobuf"),
            ),
            (
                HeaderName::from_static("x-greptime-pipeline-name"),
                HeaderValue::from_static("greptime_trace_v0"),
            ),
        ],
        "/v1/otlp/v1/traces",
        body.clone(),
        true,
    )
    .await;
    assert_eq!(StatusCode::OK, res.status());

    // write traces data without pipeline
    let res = send_req(
        &client,
        vec![(
            HeaderName::from_static("content-type"),
            HeaderValue::from_static("application/x-protobuf"),
        )],
        "/v1/otlp/v1/traces",
        body.clone(),
        true,
    )
    .await;
    assert_eq!(StatusCode::BAD_REQUEST, res.status());

    // select traces data again
    validate_data(
        "otlp_traces_with_gzip",
        &client,
        "select * from opentelemetry_traces;",
        expected,
    )
    .await;

    // The attribute columns are JSON and the event/link columns are lists, whose
    // SST encodings differ from their memtable representations.
    flush_table(&client, "opentelemetry_traces").await;
    validate_data(
        "otlp_traces_after_flush",
        &client,
        "select * from opentelemetry_traces;",
        expected,
    )
    .await;

    guard.remove_all().await;
}

/// Exercises v2 protobuf ingestion and JSON2 paths.
pub(crate) async fn test_otlp_traces_v2(
    store_type: StorageType,
) -> Result<(), Box<dyn std::error::Error>> {
    common_telemetry::init_default_ut_logging();

    let (app, mut guard) =
        setup_test_http_app_with_frontend(store_type, "test_otlp_traces_v2").await;
    let client = TestClient::new(app).await;
    let table_name = "trace_v2_spans";

    let request: ExportTraceServiceRequest = serde_json::from_value(json!({
        "resourceSpans": [{
            "resource": {
                "attributes": [
                    make_string_attr("service.name", "frontend"),
                    make_string_attr("deployment.environment", "production")
                ]
            },
            "scopeSpans": [{
                "scope": {
                    "name": "trace-v2-test",
                    "version": "1.0.0",
                    "attributes": [make_bool_attr("enabled", true)]
                },
                "spans": [{
                    "traceId": "c05d7a4ec8e1f231f02ed6e8da8655b4",
                    "spanId": "9630f2916e2f7909",
                    "name": "GET /api",
                    "kind": 2,
                    "startTimeUnixNano": "1736480942444376000",
                    "endTimeUnixNano": "1736480942444499000",
                    "attributes": [
                        make_int_attr("http.status_code", 200),
                        make_string_attr("http.route", "/api"),
                        {"key": "ratio", "value": {"doubleValue": 1.5}},
                        make_string_attr("a\"b", "quoted"),
                        make_string_attr("a\\b", "backslash")
                    ],
                    "events": [{
                        "timeUnixNano": "1736480942444400000",
                        "name": "cache.hit",
                        "attributes": [make_int_attr("event.code", 7)]
                    }],
                    "links": [{
                        "traceId": "cc9e0991a2e63d274984bd44ee669203",
                        "spanId": "8f847259b0f6e1ab",
                        "attributes": [make_string_attr("link.type", "follows_from")]
                    }],
                    "status": { "message": "", "code": 1 }
                }]
            }],
            "schemaUrl": "https://opentelemetry.io/schemas/1.4.0"
        }]
    }))?;

    let response = send_req(
        &client,
        vec![
            (
                HeaderName::from_static("content-type"),
                HeaderValue::from_static("application/x-protobuf"),
            ),
            (
                HeaderName::from_static("x-greptime-pipeline-name"),
                HeaderValue::from_static(GREPTIME_INTERNAL_TRACE_PIPELINE_V2_NAME),
            ),
            (
                HeaderName::from_static("x-greptime-trace-table-name"),
                HeaderValue::from_static(table_name),
            ),
        ],
        "/v1/otlp/v1/traces",
        request.encode_to_vec(),
        false,
    )
    .await;
    assert_eq!(StatusCode::OK, response.status());

    validate_data(
        "otlp_traces_v2_json2",
        &client,
        "select service_name, span_attributes.\"http.status_code\"::BIGINT, \
         resource_attributes.\"deployment.environment\"::STRING, \
         scope_attributes.enabled::BOOLEAN from trace_v2_spans;",
        r#"[["frontend",200,"production",true]]"#,
    )
    .await;
    validate_data(
        "otlp_traces_v2_fixed_schema",
        &client,
        "select count(*) from information_schema.columns where table_name = 'trace_v2_spans' \
         and column_name like 'span_attributes.%';",
        "[[0]]",
    )
    .await;
    validate_data(
        "otlp_traces_v2_events_links",
        &client,
        r#"select json_get_string(span_events, '$[0].name'),
                  json_get_int(span_events, '$[0].attributes."event.code"'),
                  json_get_string(span_links, '$[0].trace_id'),
                  json_get_string(span_links, '$[0].attributes."link.type"')
           from trace_v2_spans;"#,
        r#"[["cache.hit",7,"cc9e0991a2e63d274984bd44ee669203","follows_from"]]"#,
    )
    .await;
    validate_data(
        "otlp_traces_v2_escaped_keys",
        &client,
        r#"select span_attributes."a""b"::STRING, span_attributes."a\b"::STRING from trace_v2_spans;"#,
        r#"[["quoted","backslash"]]"#,
    ).await;
    validate_data(
        "otlp_traces_v2_semantics",
        &client,
        "select count(*) from information_schema.tables where table_name = 'trace_v2_spans' \
         and create_options like '%table_data_model=greptime_trace_v2%' \
         and create_options like '%greptime.semantic.pipeline=greptime_trace_v2%';",
        "[[1]]",
    )
    .await;

    // JSON2 path extraction has to resolve the same way against SST files as it
    // does against the memtable.
    flush_table(&client, "trace_v2_spans").await;
    validate_data(
        "otlp_traces_v2_json2_after_flush",
        &client,
        "select service_name, span_attributes.\"http.status_code\"::BIGINT, \
         resource_attributes.\"deployment.environment\"::STRING, \
         scope_attributes.enabled::BOOLEAN from trace_v2_spans;",
        r#"[["frontend",200,"production",true]]"#,
    )
    .await;
    validate_data(
        "otlp_traces_v2_events_links_after_flush",
        &client,
        r#"select json_get_string(span_events, '$[0].name'),
                  json_get_int(span_events, '$[0].attributes."event.code"'),
                  json_get_string(span_links, '$[0].trace_id'),
                  json_get_string(span_links, '$[0].attributes."link.type"')
           from trace_v2_spans;"#,
        r#"[["cache.hit",7,"cc9e0991a2e63d274984bd44ee669203","follows_from"]]"#,
    )
    .await;

    guard.remove_all().await;
    Ok(())
}

/// One real OTLP export must come out of `semantic_relationships` as the
/// zero-configuration chain; resources missing an identity column derive
/// nothing extra.
pub async fn test_otlp_traces_v1_entity_graph(store_type: StorageType) {
    common_telemetry::init_default_ut_logging();
    let (app, mut guard) =
        setup_test_http_app_with_frontend(store_type, "test_otlp_traces_entity_graph").await;
    let client = TestClient::new(app).await;

    let span = |trace_id: &str, span_id: &str, parent: &str, kind: u32| {
        json!({
            "traceId": trace_id,
            "spanId": span_id,
            "parentSpanId": parent,
            "name": "op",
            "kind": kind,
            "startTimeUnixNano": "1736480942444376000",
            "endTimeUnixNano": "1736480942444499000",
            "attributes": [],
            "status": { "message": "", "code": 0 }
        })
    };
    let resource_spans = |attributes: Vec<Value>, spans: Vec<Value>| {
        json!({
            "resource": { "attributes": attributes },
            "scopeSpans": [{ "scope": { "name": "graph-tests" }, "spans": spans }],
            "schemaUrl": "https://opentelemetry.io/schemas/1.4.0"
        })
    };

    // frontend: full identity (instance id + pod uid); cart: bare service —
    // no instance entity; batch: instance id but no pod uid — no runs_on.
    let req: ExportTraceServiceRequest = serde_json::from_value(json!({
        "resourceSpans": [
            resource_spans(
                vec![
                    make_string_attr("service.name", "frontend"),
                    make_string_attr("service.instance.id", "inst-1"),
                    make_string_attr("k8s.pod.uid", "uid-9"),
                    make_string_attr("k8s.pod.name", "api-1"),
                    make_string_attr("k8s.namespace.name", "default"),
                ],
                vec![span("c05d7a4ec8e1f231f02ed6e8da8655b4", "d24f921c75f68e23", "", 3)],
            ),
            resource_spans(
                vec![make_string_attr("service.name", "cart")],
                vec![span(
                    "c05d7a4ec8e1f231f02ed6e8da8655b4",
                    "9630f2916e2f7909",
                    "d24f921c75f68e23",
                    2,
                )],
            ),
            resource_spans(
                vec![
                    make_string_attr("service.name", "batch"),
                    make_string_attr("service.instance.id", "binst-1"),
                ],
                vec![span("cc9e0991a2e63d274984bd44ee669203", "8f847259b0f6e1ab", "", 1)],
            ),
        ]
    }))
    .unwrap();
    let res = send_trace_v1_req(&client, "graph_traces", req, false).await;
    assert_eq!(StatusCode::OK, res.status());

    let expected = r#"[["service","frontend","service","cart","calls"],["service.instance","batch,binst-1","service","batch","part_of"],["service.instance","frontend,inst-1","service","frontend","part_of"],["service.instance","frontend,inst-1","k8s.pod","uid-9","runs_on"]]"#;
    validate_data(
        "otlp_traces_entity_graph",
        &client,
        "select src_type, src_id, dst_type, dst_id, rel_type \
         from greptime_private.semantic_relationships \
         where observed_at >= '2025-01-01 00:00:00' order by rel_type, src_id;",
        expected,
    )
    .await;

    guard.remove_all().await;
}

pub async fn test_otlp_traces_v1(store_type: StorageType) {
    // init
    common_telemetry::init_default_ut_logging();
    let (app, mut guard) = setup_test_http_app_with_frontend(store_type, "test_otlp_traces").await;

    let content = r#"
{"resourceSpans":[{"resource":{"attributes":[{"key":"service.name","value":{"stringValue":"telemetrygen"}}],"droppedAttributesCount":0},"scopeSpans":[{"scope":{"name":"telemetrygen","version":"","attributes":[],"droppedAttributesCount":0},"spans":[{"traceId":"c05d7a4ec8e1f231f02ed6e8da8655b4","spanId":"9630f2916e2f7909","traceState":"","parentSpanId":"d24f921c75f68e23","flags":256,"name":"okey-dokey-0","kind":2,"startTimeUnixNano":"1736480942444376000","endTimeUnixNano":"1736480942444499000","attributes":[{"key":"net.peer.ip","value":{"stringValue":"1.2.3.4"}},{"key":"peer.service","value":{"stringValue":"telemetrygen-client"}}],"droppedAttributesCount":0,"events":[],"droppedEventsCount":0,"links":[],"droppedLinksCount":0,"status":{"message":"","code":0}},{"traceId":"c05d7a4ec8e1f231f02ed6e8da8655b4","spanId":"d24f921c75f68e23","traceState":"","parentSpanId":"","flags":256,"name":"lets-go","kind":3,"startTimeUnixNano":"1736480942444376000","endTimeUnixNano":"1736480942444499000","attributes":[{"key":"net.peer.ip","value":{"stringValue":"1.2.3.4"}},{"key":"peer.service","value":{"stringValue":"telemetrygen-server"}}],"droppedAttributesCount":0,"events":[],"droppedEventsCount":0,"links":[],"droppedLinksCount":0,"status":{"message":"","code":0}},{"traceId":"cc9e0991a2e63d274984bd44ee669203","spanId":"8f847259b0f6e1ab","traceState":"","parentSpanId":"eba7be77e3558179","flags":256,"name":"okey-dokey-0","kind":2,"startTimeUnixNano":"1736480942444589000","endTimeUnixNano":"1736480942444712000","attributes":[{"key":"net.peer.ip","value":{"stringValue":"1.2.3.4"}},{"key":"peer.service","value":{"stringValue":"telemetrygen-client"}}],"droppedAttributesCount":0,"events":[],"droppedEventsCount":0,"links":[],"droppedLinksCount":0,"status":{"message":"","code":0}},{"traceId":"cc9e0991a2e63d274984bd44ee669203","spanId":"eba7be77e3558179","traceState":"","parentSpanId":"","flags":256,"name":"lets-go","kind":3,"startTimeUnixNano":"1736480942444589000","endTimeUnixNano":"1736480942444712000","attributes":[{"key":"net.peer.ip","value":{"stringValue":"1.2.3.4"}},{"key":"peer.service","value":{"stringValue":"telemetrygen-server"}}],"droppedAttributesCount":0,"events":[],"droppedEventsCount":0,"links":[],"droppedLinksCount":0,"status":{"message":"","code":0}}],"schemaUrl":""}],"schemaUrl":"https://opentelemetry.io/schemas/1.4.0"}]}
"#;

    let trace_table_name = "mytable";
    let req: ExportTraceServiceRequest = serde_json::from_str(content).unwrap();
    let body = req.encode_to_vec();

    // handshake
    let client = TestClient::new(app).await;

    // write traces data
    let res = send_req(
        &client,
        vec![
            (
                HeaderName::from_static("content-type"),
                HeaderValue::from_static("application/x-protobuf"),
            ),
            (
                HeaderName::from_static("x-greptime-pipeline-name"),
                HeaderValue::from_static(GREPTIME_INTERNAL_TRACE_PIPELINE_V1_NAME),
            ),
            (
                HeaderName::from_static("x-greptime-trace-table-name"),
                HeaderValue::from_static(trace_table_name),
            ),
        ],
        "/v1/otlp/v1/traces",
        body.clone(),
        false,
    )
    .await;
    assert_eq!(StatusCode::OK, res.status());

    let expected = r#"[["telemetrygen"]]"#;
    validate_data(
        "otlp_traces",
        &client,
        &format!(
            "select service_name from {};",
            trace_services_table_name(trace_table_name)
        ),
        expected,
    )
    .await;

    // Validate operations table
    let expected = r#"[["telemetrygen","SPAN_KIND_CLIENT","lets-go"],["telemetrygen","SPAN_KIND_SERVER","okey-dokey-0"]]"#;
    validate_data(
        "otlp_traces_operations_v1",
        &client,
        &format!(
            "select service_name, span_kind, span_name from {} order by span_kind, span_name;",
            trace_operations_table_name(trace_table_name)
        ),
        expected,
    )
    .await;

    // select traces data
    let expected = r#"[[1736480942444376000,1736480942444499000,123000,null,"c05d7a4ec8e1f231f02ed6e8da8655b4","d24f921c75f68e23","SPAN_KIND_CLIENT","lets-go","STATUS_CODE_UNSET","","","telemetrygen","","telemetrygen","1.2.3.4","telemetrygen-server",[],[]],[1736480942444376000,1736480942444499000,123000,"d24f921c75f68e23","c05d7a4ec8e1f231f02ed6e8da8655b4","9630f2916e2f7909","SPAN_KIND_SERVER","okey-dokey-0","STATUS_CODE_UNSET","","","telemetrygen","","telemetrygen","1.2.3.4","telemetrygen-client",[],[]],[1736480942444589000,1736480942444712000,123000,null,"cc9e0991a2e63d274984bd44ee669203","eba7be77e3558179","SPAN_KIND_CLIENT","lets-go","STATUS_CODE_UNSET","","","telemetrygen","","telemetrygen","1.2.3.4","telemetrygen-server",[],[]],[1736480942444589000,1736480942444712000,123000,"eba7be77e3558179","cc9e0991a2e63d274984bd44ee669203","8f847259b0f6e1ab","SPAN_KIND_SERVER","okey-dokey-0","STATUS_CODE_UNSET","","","telemetrygen","","telemetrygen","1.2.3.4","telemetrygen-client",[],[]]]"#;
    validate_data("otlp_traces", &client, "select * from mytable;", expected).await;

    // `span_events` / `span_links` are JSON columns and the table is partitioned
    // on `trace_id`, so the read back has to reassemble SST files across regions.
    flush_table(&client, "mytable").await;
    validate_data(
        "otlp_traces_after_flush",
        &client,
        "select * from mytable;",
        expected,
    )
    .await;

    // The trace v1 main table carries the trace identity (events/links preserved as
    // JSON columns by the v1 model).
    validate_data(
        "otlp_traces_semantic_identity",
        &client,
        "select count(*) from information_schema.tables where table_name = 'mytable' \
         and create_options like '%greptime.semantic.signal_type=trace%' \
         and create_options like '%greptime.semantic.source=opentelemetry%' \
         and create_options like '%greptime.semantic.pipeline=greptime_trace_v1%';",
        "[[1]]",
    )
    .await;

    let expected_ddl = r#"[["mytable","CREATE TABLE IF NOT EXISTS \"mytable\" (\n  \"timestamp\" TIMESTAMP(9) NOT NULL,\n  \"timestamp_end\" TIMESTAMP(9) NULL COMPRESSION WITH(encoding = 'delta_binary_packed', type = 'zstd'),\n  \"duration_nano\" BIGINT NULL,\n  \"parent_span_id\" STRING NULL SKIPPING INDEX WITH(false_positive_rate = '0.01', granularity = '10240', type = 'BLOOM') COMPRESSION WITH(encoding = 'plain', page_size = '64KiB', type = 'zstd'),\n  \"trace_id\" STRING NULL SKIPPING INDEX WITH(false_positive_rate = '0.01', granularity = '10240', type = 'BLOOM'),\n  \"span_id\" STRING NULL COMPRESSION WITH(encoding = 'plain', page_size = '64KiB', type = 'zstd'),\n  \"span_kind\" STRING NULL,\n  \"span_name\" STRING NULL SKIPPING INDEX WITH(false_positive_rate = '0.01', granularity = '10240', type = 'BLOOM'),\n  \"span_status_code\" STRING NULL,\n  \"span_status_message\" STRING NULL,\n  \"trace_state\" STRING NULL,\n  \"scope_name\" STRING NULL,\n  \"scope_version\" STRING NULL,\n  \"service_name\" STRING NULL,\n  \"span_attributes.net.peer.ip\" STRING NULL,\n  \"span_attributes.peer.service\" STRING NULL,\n  \"span_events\" JSON NULL,\n  \"span_links\" JSON NULL,\n  TIME INDEX (\"timestamp\"),\n  PRIMARY KEY (\"service_name\")\n)\nPARTITION ON COLUMNS (\"trace_id\") (\n  \"trace_id\" < '1',\n  \"trace_id\" >= '1' AND \"trace_id\" < '2',\n  \"trace_id\" >= '2' AND \"trace_id\" < '3',\n  \"trace_id\" >= '3' AND \"trace_id\" < '4',\n  \"trace_id\" >= '4' AND \"trace_id\" < '5',\n  \"trace_id\" >= '5' AND \"trace_id\" < '6',\n  \"trace_id\" >= '6' AND \"trace_id\" < '7',\n  \"trace_id\" >= '7' AND \"trace_id\" < '8',\n  \"trace_id\" >= '8' AND \"trace_id\" < '9',\n  \"trace_id\" >= '9' AND \"trace_id\" < 'a',\n  \"trace_id\" >= 'a' AND \"trace_id\" < 'b',\n  \"trace_id\" >= 'b' AND \"trace_id\" < 'c',\n  \"trace_id\" >= 'c' AND \"trace_id\" < 'd',\n  \"trace_id\" >= 'd' AND \"trace_id\" < 'e',\n  \"trace_id\" >= 'e' AND \"trace_id\" < 'f',\n  \"trace_id\" >= 'f'\n)\nENGINE=mito\nWITH(\n  'comment' = 'Created on insertion',\n  append_mode = 'true',\n  'greptime.semantic.entity.service.id' = 'service_name',\n  'greptime.semantic.pipeline' = 'greptime_trace_v1',\n  'greptime.semantic.signal_type' = 'trace',\n  'greptime.semantic.source' = 'opentelemetry',\n  'greptime.semantic.trace.conventions' = 'https://opentelemetry.io/schemas/1.4.0',\n  table_data_model = 'greptime_trace_v1'\n)"]]"#;
    validate_data(
        "otlp_traces",
        &client,
        "show create table mytable;",
        expected_ddl,
    )
    .await;

    let expected_ddl = r#"[["mytable_services","CREATE TABLE IF NOT EXISTS \"mytable_services\" (\n  \"timestamp\" TIMESTAMP(9) NOT NULL,\n  \"service_name\" STRING NULL,\n  TIME INDEX (\"timestamp\"),\n  PRIMARY KEY (\"service_name\")\n)\n\nENGINE=mito\nWITH(\n  'comment' = 'Created on insertion',\n  append_mode = 'false'\n)"]]"#;
    validate_data(
        "otlp_traces",
        &client,
        &format!(
            "show create table {};",
            trace_services_table_name(trace_table_name)
        ),
        expected_ddl,
    )
    .await;

    // drop table
    let res = client.get("/v1/sql?sql=drop table mytable;").send().await;
    assert_eq!(res.status(), StatusCode::OK);

    // test trace table with custom partitions: 1
    let trace_table_part1 = "trace_table_part1";
    let res = send_req(
        &client,
        vec![
            (
                HeaderName::from_static("content-type"),
                HeaderValue::from_static("application/x-protobuf"),
            ),
            (
                HeaderName::from_static("x-greptime-pipeline-name"),
                HeaderValue::from_static(GREPTIME_INTERNAL_TRACE_PIPELINE_V1_NAME),
            ),
            (
                HeaderName::from_static("x-greptime-trace-table-name"),
                HeaderValue::from_static(trace_table_part1),
            ),
            (
                HeaderName::from_static("x-greptime-hints"),
                HeaderValue::from_static("trace_table_partitions=1"),
            ),
        ],
        "/v1/otlp/v1/traces",
        body.clone(),
        false,
    )
    .await;
    assert_eq!(StatusCode::OK, res.status());
    let expected_ddl = r#"[["trace_table_part1","CREATE TABLE IF NOT EXISTS \"trace_table_part1\" (\n  \"timestamp\" TIMESTAMP(9) NOT NULL,\n  \"timestamp_end\" TIMESTAMP(9) NULL COMPRESSION WITH(encoding = 'delta_binary_packed', type = 'zstd'),\n  \"duration_nano\" BIGINT NULL,\n  \"parent_span_id\" STRING NULL SKIPPING INDEX WITH(false_positive_rate = '0.01', granularity = '10240', type = 'BLOOM') COMPRESSION WITH(encoding = 'plain', page_size = '64KiB', type = 'zstd'),\n  \"trace_id\" STRING NULL SKIPPING INDEX WITH(false_positive_rate = '0.01', granularity = '10240', type = 'BLOOM'),\n  \"span_id\" STRING NULL COMPRESSION WITH(encoding = 'plain', page_size = '64KiB', type = 'zstd'),\n  \"span_kind\" STRING NULL,\n  \"span_name\" STRING NULL SKIPPING INDEX WITH(false_positive_rate = '0.01', granularity = '10240', type = 'BLOOM'),\n  \"span_status_code\" STRING NULL,\n  \"span_status_message\" STRING NULL,\n  \"trace_state\" STRING NULL,\n  \"scope_name\" STRING NULL,\n  \"scope_version\" STRING NULL,\n  \"service_name\" STRING NULL,\n  \"span_attributes.net.peer.ip\" STRING NULL,\n  \"span_attributes.peer.service\" STRING NULL,\n  \"span_events\" JSON NULL,\n  \"span_links\" JSON NULL,\n  TIME INDEX (\"timestamp\"),\n  PRIMARY KEY (\"service_name\")\n)\n\nENGINE=mito\nWITH(\n  'comment' = 'Created on insertion',\n  append_mode = 'true',\n  'greptime.semantic.entity.service.id' = 'service_name',\n  'greptime.semantic.pipeline' = 'greptime_trace_v1',\n  'greptime.semantic.signal_type' = 'trace',\n  'greptime.semantic.source' = 'opentelemetry',\n  'greptime.semantic.trace.conventions' = 'https://opentelemetry.io/schemas/1.4.0',\n  table_data_model = 'greptime_trace_v1'\n)"]]"#;
    validate_data(
        "otlp_traces",
        &client,
        "show create table trace_table_part1;",
        expected_ddl,
    )
    .await;

    // test trace table with custom partitions: 4
    let trace_table_part4 = "trace_table_part4";
    let res = send_req(
        &client,
        vec![
            (
                HeaderName::from_static("content-type"),
                HeaderValue::from_static("application/x-protobuf"),
            ),
            (
                HeaderName::from_static("x-greptime-pipeline-name"),
                HeaderValue::from_static(GREPTIME_INTERNAL_TRACE_PIPELINE_V1_NAME),
            ),
            (
                HeaderName::from_static("x-greptime-trace-table-name"),
                HeaderValue::from_static(trace_table_part4),
            ),
            (
                HeaderName::from_static("x-greptime-hints"),
                HeaderValue::from_static("trace_table_partitions=4"),
            ),
        ],
        "/v1/otlp/v1/traces",
        body.clone(),
        false,
    )
    .await;
    assert_eq!(StatusCode::OK, res.status());
    let expected_ddl = r#"[["trace_table_part4","CREATE TABLE IF NOT EXISTS \"trace_table_part4\" (\n  \"timestamp\" TIMESTAMP(9) NOT NULL,\n  \"timestamp_end\" TIMESTAMP(9) NULL COMPRESSION WITH(encoding = 'delta_binary_packed', type = 'zstd'),\n  \"duration_nano\" BIGINT NULL,\n  \"parent_span_id\" STRING NULL SKIPPING INDEX WITH(false_positive_rate = '0.01', granularity = '10240', type = 'BLOOM') COMPRESSION WITH(encoding = 'plain', page_size = '64KiB', type = 'zstd'),\n  \"trace_id\" STRING NULL SKIPPING INDEX WITH(false_positive_rate = '0.01', granularity = '10240', type = 'BLOOM'),\n  \"span_id\" STRING NULL COMPRESSION WITH(encoding = 'plain', page_size = '64KiB', type = 'zstd'),\n  \"span_kind\" STRING NULL,\n  \"span_name\" STRING NULL SKIPPING INDEX WITH(false_positive_rate = '0.01', granularity = '10240', type = 'BLOOM'),\n  \"span_status_code\" STRING NULL,\n  \"span_status_message\" STRING NULL,\n  \"trace_state\" STRING NULL,\n  \"scope_name\" STRING NULL,\n  \"scope_version\" STRING NULL,\n  \"service_name\" STRING NULL,\n  \"span_attributes.net.peer.ip\" STRING NULL,\n  \"span_attributes.peer.service\" STRING NULL,\n  \"span_events\" JSON NULL,\n  \"span_links\" JSON NULL,\n  TIME INDEX (\"timestamp\"),\n  PRIMARY KEY (\"service_name\")\n)\nPARTITION ON COLUMNS (\"trace_id\") (\n  \"trace_id\" < '4',\n  \"trace_id\" >= '4' AND \"trace_id\" < '8',\n  \"trace_id\" >= '8' AND \"trace_id\" < 'c',\n  \"trace_id\" >= 'c'\n)\nENGINE=mito\nWITH(\n  'comment' = 'Created on insertion',\n  append_mode = 'true',\n  'greptime.semantic.entity.service.id' = 'service_name',\n  'greptime.semantic.pipeline' = 'greptime_trace_v1',\n  'greptime.semantic.signal_type' = 'trace',\n  'greptime.semantic.source' = 'opentelemetry',\n  'greptime.semantic.trace.conventions' = 'https://opentelemetry.io/schemas/1.4.0',\n  table_data_model = 'greptime_trace_v1'\n)"]]"#;
    validate_data(
        "otlp_traces",
        &client,
        "show create table trace_table_part4;",
        expected_ddl,
    )
    .await;

    // test trace table with custom partitions: 32
    let trace_table_part32 = "trace_table_part32";
    let res = send_req(
        &client,
        vec![
            (
                HeaderName::from_static("content-type"),
                HeaderValue::from_static("application/x-protobuf"),
            ),
            (
                HeaderName::from_static("x-greptime-pipeline-name"),
                HeaderValue::from_static(GREPTIME_INTERNAL_TRACE_PIPELINE_V1_NAME),
            ),
            (
                HeaderName::from_static("x-greptime-trace-table-name"),
                HeaderValue::from_static(trace_table_part32),
            ),
            (
                HeaderName::from_static("x-greptime-hints"),
                HeaderValue::from_static("trace_table_partitions=32"),
            ),
        ],
        "/v1/otlp/v1/traces",
        body.clone(),
        false,
    )
    .await;
    assert_eq!(StatusCode::OK, res.status());
    let expected_ddl = r#"[["trace_table_part32","CREATE TABLE IF NOT EXISTS \"trace_table_part32\" (\n  \"timestamp\" TIMESTAMP(9) NOT NULL,\n  \"timestamp_end\" TIMESTAMP(9) NULL COMPRESSION WITH(encoding = 'delta_binary_packed', type = 'zstd'),\n  \"duration_nano\" BIGINT NULL,\n  \"parent_span_id\" STRING NULL SKIPPING INDEX WITH(false_positive_rate = '0.01', granularity = '10240', type = 'BLOOM') COMPRESSION WITH(encoding = 'plain', page_size = '64KiB', type = 'zstd'),\n  \"trace_id\" STRING NULL SKIPPING INDEX WITH(false_positive_rate = '0.01', granularity = '10240', type = 'BLOOM'),\n  \"span_id\" STRING NULL COMPRESSION WITH(encoding = 'plain', page_size = '64KiB', type = 'zstd'),\n  \"span_kind\" STRING NULL,\n  \"span_name\" STRING NULL SKIPPING INDEX WITH(false_positive_rate = '0.01', granularity = '10240', type = 'BLOOM'),\n  \"span_status_code\" STRING NULL,\n  \"span_status_message\" STRING NULL,\n  \"trace_state\" STRING NULL,\n  \"scope_name\" STRING NULL,\n  \"scope_version\" STRING NULL,\n  \"service_name\" STRING NULL,\n  \"span_attributes.net.peer.ip\" STRING NULL,\n  \"span_attributes.peer.service\" STRING NULL,\n  \"span_events\" JSON NULL,\n  \"span_links\" JSON NULL,\n  TIME INDEX (\"timestamp\"),\n  PRIMARY KEY (\"service_name\")\n)\nPARTITION ON COLUMNS (\"trace_id\") (\n  \"trace_id\" < '08',\n  \"trace_id\" >= '08' AND \"trace_id\" < '10',\n  \"trace_id\" >= '10' AND \"trace_id\" < '18',\n  \"trace_id\" >= '18' AND \"trace_id\" < '20',\n  \"trace_id\" >= '20' AND \"trace_id\" < '28',\n  \"trace_id\" >= '28' AND \"trace_id\" < '30',\n  \"trace_id\" >= '30' AND \"trace_id\" < '38',\n  \"trace_id\" >= '38' AND \"trace_id\" < '40',\n  \"trace_id\" >= '40' AND \"trace_id\" < '48',\n  \"trace_id\" >= '48' AND \"trace_id\" < '50',\n  \"trace_id\" >= '50' AND \"trace_id\" < '58',\n  \"trace_id\" >= '58' AND \"trace_id\" < '60',\n  \"trace_id\" >= '60' AND \"trace_id\" < '68',\n  \"trace_id\" >= '68' AND \"trace_id\" < '70',\n  \"trace_id\" >= '70' AND \"trace_id\" < '78',\n  \"trace_id\" >= '78' AND \"trace_id\" < '80',\n  \"trace_id\" >= '80' AND \"trace_id\" < '88',\n  \"trace_id\" >= '88' AND \"trace_id\" < '90',\n  \"trace_id\" >= '90' AND \"trace_id\" < '98',\n  \"trace_id\" >= '98' AND \"trace_id\" < 'a0',\n  \"trace_id\" >= 'a0' AND \"trace_id\" < 'a8',\n  \"trace_id\" >= 'a8' AND \"trace_id\" < 'b0',\n  \"trace_id\" >= 'b0' AND \"trace_id\" < 'b8',\n  \"trace_id\" >= 'b8' AND \"trace_id\" < 'c0',\n  \"trace_id\" >= 'c0' AND \"trace_id\" < 'c8',\n  \"trace_id\" >= 'c8' AND \"trace_id\" < 'd0',\n  \"trace_id\" >= 'd0' AND \"trace_id\" < 'd8',\n  \"trace_id\" >= 'd8' AND \"trace_id\" < 'e0',\n  \"trace_id\" >= 'e0' AND \"trace_id\" < 'e8',\n  \"trace_id\" >= 'e8' AND \"trace_id\" < 'f0',\n  \"trace_id\" >= 'f0' AND \"trace_id\" < 'f8',\n  \"trace_id\" >= 'f8'\n)\nENGINE=mito\nWITH(\n  'comment' = 'Created on insertion',\n  append_mode = 'true',\n  'greptime.semantic.entity.service.id' = 'service_name',\n  'greptime.semantic.pipeline' = 'greptime_trace_v1',\n  'greptime.semantic.signal_type' = 'trace',\n  'greptime.semantic.source' = 'opentelemetry',\n  'greptime.semantic.trace.conventions' = 'https://opentelemetry.io/schemas/1.4.0',\n  table_data_model = 'greptime_trace_v1'\n)"]]"#;
    validate_data(
        "otlp_traces",
        &client,
        "show create table trace_table_part32;",
        expected_ddl,
    )
    .await;

    // invalid partition count
    let trace_table_part_abc = "trace_table_part_abc";
    let res = send_req(
        &client,
        vec![
            (
                HeaderName::from_static("content-type"),
                HeaderValue::from_static("application/x-protobuf"),
            ),
            (
                HeaderName::from_static("x-greptime-pipeline-name"),
                HeaderValue::from_static(GREPTIME_INTERNAL_TRACE_PIPELINE_V1_NAME),
            ),
            (
                HeaderName::from_static("x-greptime-trace-table-name"),
                HeaderValue::from_static(trace_table_part_abc),
            ),
            (
                HeaderName::from_static("x-greptime-hints"),
                HeaderValue::from_static("trace_table_partitions=abc"),
            ),
        ],
        "/v1/otlp/v1/traces",
        body.clone(),
        false,
    )
    .await;
    assert_eq!(StatusCode::BAD_REQUEST, res.status());

    // write traces data with gzip
    let res = send_req(
        &client,
        vec![
            (
                HeaderName::from_static("content-type"),
                HeaderValue::from_static("application/x-protobuf"),
            ),
            (
                HeaderName::from_static("x-greptime-pipeline-name"),
                HeaderValue::from_static(GREPTIME_INTERNAL_TRACE_PIPELINE_V1_NAME),
            ),
            (
                HeaderName::from_static("x-greptime-trace-table-name"),
                HeaderValue::from_static(trace_table_name),
            ),
        ],
        "/v1/otlp/v1/traces",
        body.clone(),
        true,
    )
    .await;
    assert_eq!(StatusCode::OK, res.status());

    // select traces data again
    validate_data(
        "otlp_traces_with_gzip",
        &client,
        "select * from mytable;",
        expected,
    )
    .await;

    let coercion_table_name = "trace_type_coercion";
    let coercion_req = make_trace_v1_request(
        "type-coercion",
        vec![make_trace_v1_span(
            "00000000000000000000000000000001",
            "0000000000000001",
            "coercion-seed",
            1_736_480_942_444_376_000,
            1_736_480_942_444_499_000,
            vec![
                make_double_attr("attr_float", 1.5),
                make_int_attr("attr_int", 10),
                make_bool_attr("attr_bool", true),
            ],
        )],
    );
    let res = send_trace_v1_req(&client, coercion_table_name, coercion_req, false).await;
    assert_eq!(StatusCode::OK, res.status());

    let coercion_req = make_trace_v1_request(
        "type-coercion",
        vec![make_trace_v1_span(
            "00000000000000000000000000000002",
            "0000000000000002",
            "coercion-apply",
            1_736_480_942_444_589_000,
            1_736_480_942_444_712_000,
            vec![
                make_int_attr("attr_float", 2),
                make_string_attr("attr_int", "20"),
                make_string_attr("attr_bool", "false"),
            ],
        )],
    );
    let res = send_trace_v1_req(&client, coercion_table_name, coercion_req, false).await;
    assert_eq!(StatusCode::OK, res.status());

    let string_target_table_name = "trace_type_coercion_to_string";
    let string_target_seed_req = make_trace_v1_request(
        "type-coercion-string",
        vec![make_trace_v1_span(
            "00000000000000000000000000000021",
            "0000000000000021",
            "string-target-seed",
            1_736_480_942_444_720_000,
            1_736_480_942_444_820_000,
            vec![
                make_string_attr("attr_int", "seed"),
                make_string_attr("attr_float", "seed"),
                make_string_attr("attr_bool", "seed"),
            ],
        )],
    );
    let res = send_trace_v1_req(
        &client,
        string_target_table_name,
        string_target_seed_req,
        false,
    )
    .await;
    assert_eq!(StatusCode::OK, res.status());

    let string_target_req = make_trace_v1_request(
        "type-coercion-string",
        vec![make_trace_v1_span(
            "00000000000000000000000000000022",
            "0000000000000022",
            "string-target-apply",
            1_736_480_942_444_830_000,
            1_736_480_942_444_930_000,
            vec![
                make_int_attr("attr_int", 20),
                make_double_attr("attr_float", 2.5),
                make_bool_attr("attr_bool", false),
            ],
        )],
    );
    let res = send_trace_v1_req(&client, string_target_table_name, string_target_req, false).await;
    assert_eq!(StatusCode::OK, res.status());

    validate_data(
        "otlp_traces_v1_type_coercion_to_string_rows",
        &client,
        &format!(
            "select trace_id, \"span_attributes.attr_bool\", \"span_attributes.attr_float\", \"span_attributes.attr_int\" from {} order by trace_id;",
            string_target_table_name
        ),
        r#"[["00000000000000000000000000000021","seed","seed","seed"],["00000000000000000000000000000022","false","2.5","20"]]"#,
    )
    .await;
    validate_data(
        "otlp_traces_v1_type_coercion_to_string_schema",
        &client,
        "select column_name, lower(data_type), semantic_type from information_schema.columns where table_name = 'trace_type_coercion_to_string' and column_name in ('span_attributes.attr_bool', 'span_attributes.attr_float', 'span_attributes.attr_int') order by column_name;",
        r#"[["span_attributes.attr_bool","string","FIELD"],["span_attributes.attr_float","string","FIELD"],["span_attributes.attr_int","string","FIELD"]]"#,
    )
    .await;

    let intra_batch_prefer_non_string_table_name = "trace_type_prefer_non_string";
    let intra_batch_prefer_non_string_req = make_trace_v1_request(
        "type-prefer-non-string",
        vec![
            make_trace_v1_span(
                "00000000000000000000000000000031",
                "0000000000000031",
                "prefer-non-string-seed",
                1_736_480_942_444_940_000,
                1_736_480_942_445_040_000,
                vec![
                    make_string_attr("attr_int", "10"),
                    make_string_attr("attr_float", "1.5"),
                    make_string_attr("attr_bool", "true"),
                ],
            ),
            make_trace_v1_span(
                "00000000000000000000000000000032",
                "0000000000000032",
                "prefer-non-string-apply",
                1_736_480_942_445_050_000,
                1_736_480_942_445_150_000,
                vec![
                    make_int_attr("attr_int", 20),
                    make_double_attr("attr_float", 2.5),
                    make_bool_attr("attr_bool", false),
                ],
            ),
        ],
    );
    let res = send_trace_v1_req(
        &client,
        intra_batch_prefer_non_string_table_name,
        intra_batch_prefer_non_string_req,
        false,
    )
    .await;
    assert_eq!(StatusCode::OK, res.status());

    validate_data(
        "otlp_traces_v1_prefer_non_string_rows",
        &client,
        &format!(
            "select trace_id, \"span_attributes.attr_bool\", \"span_attributes.attr_float\", \"span_attributes.attr_int\" from {} order by trace_id;",
            intra_batch_prefer_non_string_table_name
        ),
        r#"[["00000000000000000000000000000031",true,1.5,10],["00000000000000000000000000000032",false,2.5,20]]"#,
    )
    .await;
    validate_data(
        "otlp_traces_v1_prefer_non_string_schema",
        &client,
        "select column_name, lower(data_type), semantic_type from information_schema.columns where table_name = 'trace_type_prefer_non_string' and column_name in ('span_attributes.attr_bool', 'span_attributes.attr_float', 'span_attributes.attr_int') order by column_name;",
        r#"[["span_attributes.attr_bool","boolean","FIELD"],["span_attributes.attr_float","double","FIELD"],["span_attributes.attr_int","bigint","FIELD"]]"#,
    )
    .await;

    let existing_float_table_name = "trace_type_existing_float_prefers_schema";
    let existing_float_seed_req = make_trace_v1_request(
        "type-existing-float",
        vec![make_trace_v1_span(
            "00000000000000000000000000000041",
            "0000000000000041",
            "existing-float-seed",
            1_736_480_942_445_160_000,
            1_736_480_942_445_260_000,
            vec![make_double_attr("attr_num", 1.25)],
        )],
    );
    let res = send_trace_v1_req(
        &client,
        existing_float_table_name,
        existing_float_seed_req,
        false,
    )
    .await;
    assert_eq!(StatusCode::OK, res.status());

    let existing_float_req = make_trace_v1_request(
        "type-existing-float",
        vec![
            make_trace_v1_span(
                "00000000000000000000000000000042",
                "0000000000000042",
                "existing-float-int-first",
                1_736_480_942_445_270_000,
                1_736_480_942_445_370_000,
                vec![make_int_attr("attr_num", 2)],
            ),
            make_trace_v1_span(
                "00000000000000000000000000000043",
                "0000000000000043",
                "existing-float-float-later",
                1_736_480_942_445_380_000,
                1_736_480_942_445_480_000,
                vec![make_double_attr("attr_num", 3.5)],
            ),
        ],
    );
    let res = send_trace_v1_req(
        &client,
        existing_float_table_name,
        existing_float_req,
        false,
    )
    .await;
    assert_eq!(StatusCode::OK, res.status());

    validate_data(
        "otlp_traces_v1_existing_float_prefers_schema_rows",
        &client,
        &format!(
            "select trace_id, \"span_attributes.attr_num\" from {} order by trace_id;",
            existing_float_table_name
        ),
        r#"[["00000000000000000000000000000041",1.25],["00000000000000000000000000000042",2.0],["00000000000000000000000000000043",3.5]]"#,
    )
    .await;
    validate_data(
        "otlp_traces_v1_existing_float_prefers_schema_type",
        &client,
        "select column_name, lower(data_type), semantic_type from information_schema.columns where table_name = 'trace_type_existing_float_prefers_schema' and column_name = 'span_attributes.attr_num';",
        r#"[["span_attributes.attr_num","double","FIELD"]]"#,
    )
    .await;

    let existing_int_table_name = "trace_type_existing_int_widens_to_float";
    let existing_int_seed_req = make_trace_v1_request(
        "type-existing-int",
        vec![make_trace_v1_span(
            "00000000000000000000000000000051",
            "0000000000000051",
            "existing-int-seed",
            1_736_480_942_445_490_000,
            1_736_480_942_445_590_000,
            vec![make_int_attr("attr_num", 1)],
        )],
    );
    let res = send_trace_v1_req(
        &client,
        existing_int_table_name,
        existing_int_seed_req,
        false,
    )
    .await;
    assert_eq!(StatusCode::OK, res.status());

    let existing_int_req = make_trace_v1_request(
        "type-existing-int",
        vec![
            make_trace_v1_span(
                "00000000000000000000000000000052",
                "0000000000000052",
                "existing-int-upcast-int",
                1_736_480_942_445_600_000,
                1_736_480_942_445_700_000,
                vec![make_int_attr("attr_num", 2)],
            ),
            make_trace_v1_span(
                "00000000000000000000000000000053",
                "0000000000000053",
                "existing-int-upcast-float",
                1_736_480_942_445_710_000,
                1_736_480_942_445_810_000,
                vec![make_double_attr("attr_num", 3.5)],
            ),
        ],
    );
    let res = send_trace_v1_req(&client, existing_int_table_name, existing_int_req, false).await;
    assert_eq!(StatusCode::OK, res.status());

    // Trace schema reconciliation widens the existing column through a direct
    // alter-table call, so it must identify itself as an OTLP auto alteration.
    wait_for_event_data(
        &client,
        "SELECT DISTINCT json_to_string(event_context) FROM greptime_private.events WHERE type = 'alter_table' AND json_get_string(procedure_trigger, 'type') = 'Submitted' AND json_get_string(event_context, 'protocol') = 'otlp' AND json_get_string(event_context, 'reason') = 'auto_alter'",
        r#"[["{\"protocol\":\"otlp\",\"reason\":\"auto_alter\"}"]]"#,
    )
    .await;

    validate_data(
        "otlp_traces_v1_existing_int_widens_rows",
        &client,
        &format!(
            "select trace_id, \"span_attributes.attr_num\" from {} order by trace_id;",
            existing_int_table_name
        ),
        r#"[["00000000000000000000000000000051",1.0],["00000000000000000000000000000052",2.0],["00000000000000000000000000000053",3.5]]"#,
    )
    .await;
    validate_data(
        "otlp_traces_v1_existing_int_widens_type",
        &client,
        "select column_name, lower(data_type), semantic_type from information_schema.columns where table_name = 'trace_type_existing_int_widens_to_float' and column_name = 'span_attributes.attr_num';",
        r#"[["span_attributes.attr_num","double","FIELD"]]"#,
    )
    .await;

    let existing_int_atomic_table_name = "trace_type_existing_int_widen_atomic";
    let existing_int_atomic_seed_req = make_trace_v1_request(
        "type-existing-int-atomic",
        vec![make_trace_v1_span(
            "00000000000000000000000000000054",
            "0000000000000054",
            "existing-int-atomic-seed",
            1_736_480_942_445_720_000,
            1_736_480_942_445_820_000,
            vec![
                make_int_attr("attr_num", 1),
                make_int_attr("attr_parse", 10),
            ],
        )],
    );
    let res = send_trace_v1_req(
        &client,
        existing_int_atomic_table_name,
        existing_int_atomic_seed_req,
        false,
    )
    .await;
    assert_eq!(StatusCode::OK, res.status());

    let existing_int_atomic_req = make_trace_v1_request(
        "type-existing-int-atomic",
        vec![make_trace_v1_span(
            "00000000000000000000000000000055",
            "0000000000000055",
            "existing-int-atomic-invalid",
            1_736_480_942_445_830_000,
            1_736_480_942_445_930_000,
            vec![
                make_double_attr("attr_num", 3.5),
                make_string_attr("attr_parse", "not_a_number"),
            ],
        )],
    );
    let res = send_trace_v1_req(
        &client,
        existing_int_atomic_table_name,
        existing_int_atomic_req,
        false,
    )
    .await;
    assert_eq!(StatusCode::BAD_REQUEST, res.status());
    let body = res.bytes().await;
    let status = GoogleRpcStatus::decode(body.as_ref()).unwrap();
    assert!(
        status
            .message
            .contains("Accepted 0 spans, rejected 1 spans"),
        "unexpected error body: {status:?}"
    );

    validate_data(
        "otlp_traces_v1_existing_int_widen_atomic_rows",
        &client,
        &format!(
            "select trace_id, \"span_attributes.attr_num\", \"span_attributes.attr_parse\" from {} order by trace_id;",
            existing_int_atomic_table_name
        ),
        r#"[["00000000000000000000000000000054",1,10]]"#,
    )
    .await;
    validate_data(
        "otlp_traces_v1_existing_int_widen_atomic_types",
        &client,
        "select column_name, lower(data_type), semantic_type from information_schema.columns where table_name = 'trace_type_existing_int_widen_atomic' and column_name in ('span_attributes.attr_num', 'span_attributes.attr_parse') order by column_name;",
        r#"[["span_attributes.attr_num","bigint","FIELD"],["span_attributes.attr_parse","bigint","FIELD"]]"#,
    )
    .await;

    let existing_int_float_only_table_name = "trace_type_existing_int_float_only";
    let existing_int_float_only_seed_req = make_trace_v1_request(
        "type-existing-int-float-only",
        vec![make_trace_v1_span(
            "00000000000000000000000000000061",
            "0000000000000061",
            "existing-int-float-only-seed",
            1_736_480_942_445_820_000,
            1_736_480_942_445_920_000,
            vec![make_int_attr("attr_num", 1)],
        )],
    );
    let res = send_trace_v1_req(
        &client,
        existing_int_float_only_table_name,
        existing_int_float_only_seed_req,
        false,
    )
    .await;
    assert_eq!(StatusCode::OK, res.status());

    let existing_int_float_only_req = make_trace_v1_request(
        "type-existing-int-float-only",
        vec![make_trace_v1_span(
            "00000000000000000000000000000062",
            "0000000000000062",
            "existing-int-float-only-apply",
            1_736_480_942_445_930_000,
            1_736_480_942_446_030_000,
            vec![make_double_attr("attr_num", 2.5)],
        )],
    );
    let res = send_trace_v1_req(
        &client,
        existing_int_float_only_table_name,
        existing_int_float_only_req,
        false,
    )
    .await;
    assert_eq!(StatusCode::OK, res.status());

    validate_data(
        "otlp_traces_v1_existing_int_float_only_rows",
        &client,
        &format!(
            "select trace_id, \"span_attributes.attr_num\" from {} order by trace_id;",
            existing_int_float_only_table_name
        ),
        r#"[["00000000000000000000000000000061",1.0],["00000000000000000000000000000062",2.5]]"#,
    )
    .await;
    validate_data(
        "otlp_traces_v1_existing_int_float_only_type",
        &client,
        "select column_name, lower(data_type), semantic_type from information_schema.columns where table_name = 'trace_type_existing_int_float_only' and column_name = 'span_attributes.attr_num';",
        r#"[["span_attributes.attr_num","double","FIELD"]]"#,
    )
    .await;

    validate_data(
        "otlp_traces_v1_type_coercion_rows",
        &client,
        &format!(
            "select trace_id, \"span_attributes.attr_int\", \"span_attributes.attr_bool\" from {} order by trace_id;",
            coercion_table_name
        ),
        r#"[["00000000000000000000000000000001",10,true],["00000000000000000000000000000002",20,false]]"#,
    )
    .await;
    validate_data(
        "otlp_traces_v1_type_coercion_float_sum",
        &client,
        &format!(
            "select sum(\"span_attributes.attr_float\") from {};",
            coercion_table_name
        ),
        r#"[[3.5]]"#,
    )
    .await;
    validate_data(
        "otlp_traces_v1_type_coercion_schema",
        &client,
        "select column_name, lower(data_type), semantic_type from information_schema.columns where table_name = 'trace_type_coercion' and column_name in ('span_attributes.attr_bool', 'span_attributes.attr_float', 'span_attributes.attr_int') order by column_name;",
        r#"[["span_attributes.attr_bool","boolean","FIELD"],["span_attributes.attr_float","double","FIELD"],["span_attributes.attr_int","bigint","FIELD"]]"#,
    )
    .await;

    let abort_table_name = "trace_type_abort";
    let abort_seed_req = make_trace_v1_request(
        "type-abort",
        vec![make_trace_v1_span(
            "00000000000000000000000000000011",
            "0000000000000011",
            "abort-seed",
            1_736_480_942_444_800_000,
            1_736_480_942_444_900_000,
            vec![make_int_attr("attr_int", 10)],
        )],
    );
    let res = send_trace_v1_req(&client, abort_table_name, abort_seed_req, false).await;
    assert_eq!(StatusCode::OK, res.status());

    let abort_req = make_trace_v1_request(
        "type-abort",
        vec![
            make_trace_v1_span(
                "00000000000000000000000000000012",
                "0000000000000012",
                "abort-parseable",
                1_736_480_942_445_000_000,
                1_736_480_942_445_100_000,
                vec![make_string_attr("attr_int", "20")],
            ),
            make_trace_v1_span(
                "00000000000000000000000000000013",
                "0000000000000013",
                "abort-unparsable",
                1_736_480_942_445_200_000,
                1_736_480_942_445_300_000,
                vec![make_string_attr("attr_int", "not_a_number")],
            ),
        ],
    );
    let res = send_trace_v1_req(&client, abort_table_name, abort_req, false).await;
    assert_eq!(StatusCode::OK, res.status());
    let body = ExportTraceServiceResponse::decode(res.bytes().await).unwrap();
    let partial_success = body.partial_success.as_ref().unwrap();
    assert_eq!(partial_success.rejected_spans, 1);
    assert!(
        partial_success
            .error_message
            .contains("Accepted 1 spans, rejected 1 spans"),
        "unexpected partial success body: {body:?}"
    );
    assert!(
        partial_success.error_message.contains(
            "Rejected span 00000000000000000000000000000013:0000000000000013 (InvalidArguments)"
        ),
        "unexpected partial success body: {body:?}"
    );
    // The rejection must name the column, the failing value and the target type,
    // otherwise locating the bad attribute needs a collector-side capture.
    assert!(
        partial_success.error_message.contains(
            "failed to coerce trace column 'span_attributes.attr_int' in table \
             'trace_type_abort' from String(\"not_a_number\") to Int64"
        ),
        "unexpected partial success body: {body:?}"
    );

    validate_data(
        "otlp_traces_v1_type_abort_rows",
        &client,
        &format!(
            "select trace_id, \"span_attributes.attr_int\" from {} order by trace_id",
            abort_table_name
        ),
        r#"[["00000000000000000000000000000011",10],["00000000000000000000000000000012",20]]"#,
    )
    .await;

    let chunk_failure_req = make_trace_v1_request(
        "type-discard",
        vec![
            make_trace_v1_span(
                "00000000000000000000000000000021",
                "0000000000000021",
                "discard-one",
                1_736_480_942_445_400_000,
                1_736_480_942_445_500_000,
                vec![make_string_attr("attr_text", "alpha")],
            ),
            make_trace_v1_span(
                "00000000000000000000000000000022",
                "0000000000000022",
                "discard-two",
                1_736_480_942_445_600_000,
                1_736_480_942_445_700_000,
                vec![make_string_attr("attr_text", "beta")],
            ),
        ],
    );
    let res = send_trace_v1_req_with_db(
        &client,
        "nonexistent",
        "trace_chunk_discard",
        chunk_failure_req,
        false,
    )
    .await;
    assert_eq!(StatusCode::BAD_REQUEST, res.status());
    let body = GoogleRpcStatus::decode(res.bytes().await.as_ref()).unwrap();
    assert!(
        body.message.contains("Accepted 0 spans, rejected 2 spans"),
        "unexpected error body: {body:?}"
    );
    assert!(
        body.message
            .contains("Discarded 2 spans after pre-write request failure"),
        "unexpected error body: {body:?}"
    );

    // Raw bytes and JSONB values of `x` from different resources share one chunk.
    // That conflict must not keep the unrelated resource `c` out of schema
    // planning: `n` is planned as String, so `c`'s value is not coerced to the
    // Int64 that per-span writes would pick from resource `a` first.
    let mixed_table_name = "trace_type_mixed_binary_json";
    let mixed_resources = [
        (
            "mixed-a",
            vec![
                json!({"key": "x", "value": {"bytesValue": "AQI="}}),
                make_int_attr("n", 1),
            ],
        ),
        (
            "mixed-b",
            vec![json!({"key": "x", "value": {"arrayValue": {"values": [{"intValue": "1"}]}}})],
        ),
        ("mixed-c", vec![make_string_attr("n", "abc")]),
    ];
    let mut mixed_req = ExportTraceServiceRequest::default();
    for (i, (service_name, attributes)) in mixed_resources.into_iter().enumerate() {
        let id = 0x71 + i;
        mixed_req.resource_spans.extend(
            make_trace_v1_request(
                service_name,
                vec![make_trace_v1_span(
                    &format!("{id:032x}"),
                    &format!("{id:016x}"),
                    service_name,
                    1_736_480_942_446_000_000,
                    1_736_480_942_446_100_000,
                    attributes,
                )],
            )
            .resource_spans,
        );
    }
    let res = send_trace_v1_req(&client, mixed_table_name, mixed_req, false).await;
    assert_eq!(StatusCode::OK, res.status());
    validate_data(
        "otlp_traces_v1_mixed_binary_json_rows",
        &client,
        &format!(
            "select service_name, \"span_attributes.n\" from {} order by service_name",
            mixed_table_name
        ),
        r#"[["mixed-a","1"],["mixed-c","abc"]]"#,
    )
    .await;

    guard.remove_all().await;
}

#[apply(both_deployment_cases)]
async fn test_otlp_logs_skip_wal(distributed: bool) {
    let mut cases = Vec::new();
    let logs = make_log_request(vec![json!({
        "timeUnixNano": "1700000000000000000",
        "body": {"stringValue": "wal test"}
    })]);
    cases.push(HttpWalCase::new(
        "OTLP logs",
        "/v1/otlp/v1/logs",
        "application/x-protobuf",
        logs.encode_to_vec(),
    ));
    check_http_skip_wal("otlp_logs", &cases, distributed).await;
}

pub async fn test_otlp_logs(store_type: StorageType) {
    common_telemetry::init_default_ut_logging();
    let (app, mut guard) = setup_test_http_app_with_frontend(store_type, "test_otlp_logs").await;

    let client = TestClient::new(app).await;
    let content = r#"
{"resourceLogs":[{"resource":{"attributes":[],"droppedAttributesCount":0},"scopeLogs":[{"scope":{"name":"","version":"","attributes":[{"key":"instance_num","value":{"stringValue":"10"}}],"droppedAttributesCount":0},"logRecords":[{"timeUnixNano":"1736413568497632000","observedTimeUnixNano":"0","severityNumber":9,"severityText":"Info","body":{"stringValue":"the message line one"},"attributes":[{"key":"app","value":{"stringValue":"server1"}}],"droppedAttributesCount":0,"flags":0,"traceId":"f665100a612542b69cc362fe2ae9d3bf","spanId":"e58f01c4c69f4488"}],"schemaUrl":""}],"schemaUrl":"https://opentelemetry.io/schemas/1.4.0"},{"resource":{"attributes":[],"droppedAttributesCount":0},"scopeLogs":[{"scope":{"name":"","version":"","attributes":[],"droppedAttributesCount":0},"logRecords":[{"timeUnixNano":"1736413568538897000","observedTimeUnixNano":"0","severityNumber":9,"severityText":"Info","body":{"stringValue":"the message line two"},"attributes":[{"key":"app","value":{"stringValue":"server2"}}],"droppedAttributesCount":0,"flags":0,"traceId":"f665100a612542b69cc362fe2ae9d3bf","spanId":"e58f01c4c69f4488"}],"schemaUrl":""}],"schemaUrl":"https://opentelemetry.io/schemas/1.4.0"}]}
"#;

    let req: ExportLogsServiceRequest = serde_json::from_str(content).unwrap();
    let body = req.encode_to_vec();

    {
        // write log data
        let res = send_req(
            &client,
            vec![(
                HeaderName::from_static("content-type"),
                HeaderValue::from_static("application/x-protobuf"),
            )],
            "/v1/otlp/v1/logs?db=public",
            body.clone(),
            false,
        )
        .await;
        assert_eq!(StatusCode::OK, res.status());
        let expected = "[[1736413568497632000,\"f665100a612542b69cc362fe2ae9d3bf\",\"e58f01c4c69f4488\",\"Info\",9,\"the message line one\",{\"app\":\"server1\"},0,null,\"\",\"\",{\"instance_num\":\"10\"},\"\",{},\"https://opentelemetry.io/schemas/1.4.0\",null,null],[1736413568538897000,\"f665100a612542b69cc362fe2ae9d3bf\",\"e58f01c4c69f4488\",\"Info\",9,\"the message line two\",{\"app\":\"server2\"},0,null,\"\",\"\",{},\"\",{},\"https://opentelemetry.io/schemas/1.4.0\",null,null]]";
        validate_data(
            "otlp_logs",
            &client,
            "select * from opentelemetry_logs;",
            expected,
        )
        .await;

        // The attribute columns are JSON, whose SST encoding differs from their
        // memtable representation.
        flush_table(&client, "opentelemetry_logs").await;
        validate_data(
            "otlp_logs_after_flush",
            &client,
            "select * from opentelemetry_logs;",
            expected,
        )
        .await;

        // The auto-created log table carries the log identity.
        validate_data(
            "otlp_logs_semantic_identity",
            &client,
            "select count(*) from information_schema.tables where table_name = 'opentelemetry_logs' \
             and create_options like '%greptime.semantic.signal_type=log%' \
             and create_options like '%greptime.semantic.source=opentelemetry%' \
             and create_options like '%table_data_model=greptime_log_v1%' \
             and create_options like '%greptime.semantic.pipeline=greptime_log_v1%';",
            "[[1]]",
        )
        .await;
        validate_data(
            "otlp_logs_v1_keys_and_indexes",
            &client,
            "select column_name, constraint_name, ordinal_position from information_schema.key_column_usage \
             where table_name = 'opentelemetry_logs' order by constraint_name, ordinal_position, column_name;",
            r#"[["service_name","PRIMARY",1],["scope_name","PRIMARY",2],["timestamp","TIME INDEX",1]]"#,
        )
        .await;
        validate_data(
            "otlp_logs_v1_column_indexes",
            &client,
            "select index_name, column_name from information_schema.statistics \
             where table_name = 'opentelemetry_logs' and index_name like '%INDEX_%' order by index_name;",
            r#"[["FULLTEXT_INDEX_body","body"],["SKIPPING_INDEX_trace_id","trace_id"]]"#,
        )
        .await;

        // Write another batch after the table exists. This verifies existing-schema
        // alignment accepts the built-in JSONB columns in direct OTLP logs.
        let res = send_req(
            &client,
            vec![(
                HeaderName::from_static("content-type"),
                HeaderValue::from_static("application/x-protobuf"),
            )],
            "/v1/otlp/v1/logs?db=public",
            body.clone(),
            false,
        )
        .await;
        assert_eq!(StatusCode::OK, res.status());
        validate_data(
            "otlp_logs_multiple_batches",
            &client,
            "select count(*) from opentelemetry_logs;",
            "[[4]]",
        )
        .await;
    }

    {
        // write log data with selector
        let res = send_req(
            &client,
            vec![
                (
                    HeaderName::from_static("content-type"),
                    HeaderValue::from_static("application/x-protobuf"),
                ),
                (
                    HeaderName::from_static("x-greptime-log-table-name"),
                    HeaderValue::from_static("cus_logs"),
                ),
                (
                    HeaderName::from_static("x-greptime-log-extract-keys"),
                    HeaderValue::from_static("resource-attr,instance_num,app,not-exist"),
                ),
            ],
            "/v1/otlp/v1/logs?db=public",
            body.clone(),
            false,
        )
        .await;
        assert_eq!(StatusCode::OK, res.status());

        let expected = "[[1736413568538897000,\"f665100a612542b69cc362fe2ae9d3bf\",\"e58f01c4c69f4488\",\"Info\",9,\"the message line two\",{\"app\":\"server2\"},0,null,\"\",\"\",{},\"\",{},\"https://opentelemetry.io/schemas/1.4.0\",null,null,null,\"server2\"],[1736413568497632000,\"f665100a612542b69cc362fe2ae9d3bf\",\"e58f01c4c69f4488\",\"Info\",9,\"the message line one\",{\"app\":\"server1\"},0,null,\"\",\"\",{\"instance_num\":\"10\"},\"\",{},\"https://opentelemetry.io/schemas/1.4.0\",null,null,\"10\",\"server1\"]]";
        validate_data(
            "otlp_logs_with_selector",
            &client,
            "select * from cus_logs;",
            expected,
        )
        .await;
    }

    {
        // test same selector with multiple value
        let content = r#"
        {"resourceLogs":[{"resource":{"attributes":[{"key":"fromwhere","value":{"stringValue":"resource"}}],"droppedAttributesCount":0},"scopeLogs":[{"scope":{"name":"","version":"","attributes":[{"key":"fromwhere","value":{"stringValue":"scope"}}],"droppedAttributesCount":0},"logRecords":[{"timeUnixNano":"1736413568497632000","observedTimeUnixNano":"0","severityNumber":9,"severityText":"Info","body":{"stringValue":"the message line one"},"attributes":[{"key":"app","value":{"stringValue":"server"}},{"key":"fromwhere","value":{"stringValue":"log_attr"}}],"droppedAttributesCount":0,"flags":0,"traceId":"f665100a612542b69cc362fe2ae9d3bf","spanId":"e58f01c4c69f4488"}],"schemaUrl":""}],"schemaUrl":"https://opentelemetry.io/schemas/1.4.0"}]}
        "#;
        let req: ExportLogsServiceRequest = serde_json::from_str(content).unwrap();
        let body = req.encode_to_vec();
        let res = send_req(
            &client,
            vec![
                (
                    HeaderName::from_static("content-type"),
                    HeaderValue::from_static("application/x-protobuf"),
                ),
                (
                    HeaderName::from_static("x-greptime-log-table-name"),
                    HeaderValue::from_static("logs2"),
                ),
                (
                    HeaderName::from_static("x-greptime-log-extract-keys"),
                    HeaderValue::from_static("fromwhere"),
                ),
            ],
            "/v1/otlp/v1/logs?db=public",
            body.clone(),
            false,
        )
        .await;
        assert_eq!(StatusCode::OK, res.status());

        let expected = "[[1736413568497632000,\"f665100a612542b69cc362fe2ae9d3bf\",\"e58f01c4c69f4488\",\"Info\",9,\"the message line one\",{\"app\":\"server\",\"fromwhere\":\"log_attr\"},0,null,\"\",\"\",{\"fromwhere\":\"scope\"},\"\",{\"fromwhere\":\"resource\"},\"https://opentelemetry.io/schemas/1.4.0\",null,null,\"log_attr\"]]";
        validate_data(
            "otlp_logs_with_selector_overlapping",
            &client,
            "select * from logs2;",
            expected,
        )
        .await;
    }

    {
        // The built-in `service_name` comes from the resource `service.name`, and log
        // tables declare no entity.
        let table_name = "otlp_logs_semantic";
        let now_nanos = common_time::util::current_time_millis() * 1_000_000;
        let mut record = make_log_record(
            "00000000000000000000000000000005",
            "0000000000000005",
            now_nanos,
            "semantic layer",
            vec![],
        );
        record["eventName"] = json!("checkout.completed");
        record["observedTimeUnixNano"] = json!((now_nanos + 1).to_string());
        let mut req = make_log_request(vec![record]);
        req.resource_logs[0].resource.as_mut().unwrap().attributes =
            serde_json::from_value(json!([
                {"key": "service.name", "value": {"stringValue": "checkout"}}
            ]))
            .unwrap();
        // The first write creates the v1 table; the second reads its marker back.
        for _ in 0..2 {
            let res = send_log_req(&client, table_name, None, req.clone(), false).await;
            assert_eq!(res.status(), StatusCode::OK, "{:?}", res.text().await);
        }

        validate_data(
            "otlp_logs_semantic_table_semantics",
            &client,
            &format!(
                "select signal_type, source, pipeline, entity_declarations from information_schema.table_semantics where table_name = '{table_name}';"
            ),
            r#"[["log","opentelemetry","greptime_log_v1",null]]"#,
        )
        .await;
        let row = format!(r#"["checkout","checkout.completed",{}]"#, now_nanos + 1);
        validate_data(
            "otlp_logs_semantic_v1_columns",
            &client,
            &format!("select service_name, event_name, observed_timestamp from {table_name};"),
            &format!("[{row},{row}]"),
        )
        .await;
    }

    {
        let existing_table_name = "otlp_logs_existing_schema";
        let res = execute_sql(
            &client,
            &format!(
                "create table {existing_table_name} (\"timestamp\" timestamp(3) time index, trace_id string, host string, body string, primary key(trace_id, host))"
            ),
        )
        .await;
        assert_eq!(res.status(), StatusCode::OK, "{:?}", res.text().await);

        let req = make_log_request(vec![make_log_record(
            "00000000000000000000000000000001",
            "0000000000000001",
            1_736_413_568_497_632_000,
            "existing schema",
            vec![make_int_attr("host", 42)],
        )]);
        let res = send_log_req(&client, existing_table_name, Some("host"), req, false).await;
        assert_eq!(res.status(), StatusCode::OK, "{:?}", res.text().await);

        validate_data(
            "otlp_logs_existing_schema_rows",
            &client,
            &format!(
                "select trace_id, host, body, \"timestamp\" from {existing_table_name} order by trace_id;"
            ),
            r#"[["00000000000000000000000000000001","42","existing schema",1736413568497]]"#,
        )
        .await;
        validate_data(
            "otlp_logs_existing_schema_semantic_types",
            &client,
            "select column_name, semantic_type from information_schema.columns where table_name = 'otlp_logs_existing_schema' and column_name in ('timestamp', 'trace_id', 'host', 'scope_name') order by column_name;",
            r#"[["host","TAG"],["scope_name","FIELD"],["timestamp","TIMESTAMP"],["trace_id","TAG"]]"#,
        )
        .await;
        // Tables without the v1 marker keep the legacy built-in columns.
        validate_data(
            "otlp_logs_existing_schema_no_v1_columns",
            &client,
            "select count(*) from information_schema.columns where table_name = 'otlp_logs_existing_schema' and column_name in ('service_name', 'event_name', 'observed_timestamp');",
            "[[0]]",
        )
        .await;
    }

    {
        let existing_field_table_name = "otlp_logs_existing_string_field";
        let res = execute_sql(
            &client,
            &format!(
                "create table {existing_field_table_name} (\"timestamp\" timestamp(3) time index, host string, body string)"
            ),
        )
        .await;
        assert_eq!(res.status(), StatusCode::OK, "{:?}", res.text().await);

        let req = make_log_request(vec![make_log_record(
            "00000000000000000000000000000004",
            "0000000000000004",
            1_736_413_568_497_700_000,
            "existing string field",
            vec![make_int_attr("host", 42)],
        )]);
        let res = send_log_req(&client, existing_field_table_name, Some("host"), req, false).await;
        assert_eq!(res.status(), StatusCode::OK, "{:?}", res.text().await);

        validate_data(
            "otlp_logs_existing_string_field_rows",
            &client,
            &format!(
                "select host, body, \"timestamp\" from {existing_field_table_name} order by body;"
            ),
            r#"[["42","existing string field",1736413568497]]"#,
        )
        .await;
        validate_data(
            "otlp_logs_existing_string_field_semantic_type",
            &client,
            "select column_name, semantic_type from information_schema.columns where table_name = 'otlp_logs_existing_string_field' and column_name = 'host';",
            r#"[["host","FIELD"]]"#,
        )
        .await;
    }

    {
        let missing_pk_table_name = "otlp_logs_missing_pk";
        let res = execute_sql(
            &client,
            &format!(
                "create table {missing_pk_table_name} (\"timestamp\" timestamp(9) time index, host string, body string, primary key(host))"
            ),
        )
        .await;
        assert_eq!(res.status(), StatusCode::OK, "{:?}", res.text().await);

        let req = make_log_request(vec![make_log_record(
            "00000000000000000000000000000002",
            "0000000000000002",
            1_736_413_568_498_000_000,
            "missing host",
            vec![make_string_attr("not_host", "node-a")],
        )]);
        let res = send_log_req(&client, missing_pk_table_name, None, req, false).await;
        assert_eq!(res.status(), StatusCode::OK, "{:?}", res.text().await);

        validate_data(
            "otlp_logs_missing_pk_rows",
            &client,
            &format!("select host, body from {missing_pk_table_name};"),
            r#"[[null,"missing host"]]"#,
        )
        .await;
    }

    {
        let incompatible_table_name = "otlp_logs_incompatible_schema";
        let res = execute_sql(
            &client,
            &format!(
                "create table {incompatible_table_name} (\"timestamp\" timestamp(9) time index, host bigint, primary key(host))"
            ),
        )
        .await;
        assert_eq!(res.status(), StatusCode::OK, "{:?}", res.text().await);

        let req = make_log_request(vec![make_log_record(
            "00000000000000000000000000000003",
            "0000000000000003",
            1_736_413_568_499_000_000,
            "bad host",
            vec![make_string_attr("host", "node-a")],
        )]);
        let res = send_log_req(&client, incompatible_table_name, Some("host"), req, false).await;
        let status = res.status();
        let body = res.text().await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");
        assert!(
            body.contains("failed to align log column 'host'"),
            "unexpected error body: {body}"
        );
        validate_data(
            "otlp_logs_incompatible_schema_rows",
            &client,
            &format!("select count(*) from {incompatible_table_name};"),
            "[[0]]",
        )
        .await;
    }

    guard.remove_all().await;
}

#[apply(both_deployment_cases)]
async fn test_loki_skip_wal(distributed: bool) {
    let mut cases = vec![HttpWalCase::new(
        "Loki JSON",
        "/v1/loki/api/v1/push",
        "application/json",
        r#"{"streams":[{"stream":{"host":"a"},"values":[["1700000000000000000","wal test"]]}]}"#,
    )];
    let loki = loki_proto::logproto::PushRequest {
        streams: vec![loki_proto::logproto::StreamAdapter {
            labels: r#"{host="a"}"#.to_string(),
            entries: vec![loki_proto::logproto::EntryAdapter {
                timestamp: Some(loki_proto::prost_types::Timestamp {
                    seconds: 1700000000,
                    nanos: 0,
                }),
                line: "wal test".to_string(),
                ..Default::default()
            }],
            ..Default::default()
        }],
    };
    cases.push(HttpWalCase::new(
        "Loki protobuf",
        "/v1/loki/api/v1/push",
        "application/x-protobuf",
        prom_store::snappy_compress(&loki.encode_to_vec()).unwrap(),
    ));
    check_http_skip_wal("loki", &cases, distributed).await;
}

pub async fn test_loki_pb_logs(store_type: StorageType) {
    common_telemetry::init_default_ut_logging();
    let (app, mut guard) = setup_test_http_app_with_frontend(store_type, "test_loki_pb_logs").await;

    let client = TestClient::new(app).await;

    // init loki request
    let req: PushRequest = PushRequest {
        streams: vec![StreamAdapter {
            labels: r#"{service="test",source="integration",wadaxi="do anything"}"#.to_string(),
            entries: vec![
                EntryAdapter {
                    timestamp: Some(Timestamp::from_str("2024-11-07T10:53:50").unwrap()),
                    line: "this is a log message".to_string(),
                    structured_metadata: vec![
                        LabelPairAdapter {
                            name: "key1".to_string(),
                            value: "value1".to_string(),
                        },
                        LabelPairAdapter {
                            name: "key2".to_string(),
                            value: "value2".to_string(),
                        },
                    ],
                    parsed: vec![],
                },
                EntryAdapter {
                    timestamp: Some(Timestamp::from_str("2024-11-07T10:53:51").unwrap()),
                    line: "this is a log message 2".to_string(),
                    structured_metadata: vec![LabelPairAdapter {
                        name: "key3".to_string(),
                        value: "value3".to_string(),
                    }],
                    parsed: vec![],
                },
                EntryAdapter {
                    timestamp: Some(Timestamp::from_str("2024-11-07T10:53:52").unwrap()),
                    line: "this is a log message 2".to_string(),
                    structured_metadata: vec![],
                    parsed: vec![],
                },
            ],
            hash: rand::random(),
        }],
    };
    let encode = req.encode_to_vec();
    let body = prom_store::snappy_compress(&encode).unwrap();

    // write to loki
    let res = send_req(
        &client,
        vec![
            (
                HeaderName::from_static("content-type"),
                HeaderValue::from_static("application/x-protobuf"),
            ),
            (
                HeaderName::from_static("content-encoding"),
                HeaderValue::from_static("snappy"),
            ),
            (
                HeaderName::from_static("accept-encoding"),
                HeaderValue::from_static("identity"),
            ),
            (
                HeaderName::from_static(GREPTIME_LOG_TABLE_NAME_HEADER_NAME),
                HeaderValue::from_static("loki_table_name"),
            ),
        ],
        "/v1/loki/api/v1/push",
        body,
        false,
    )
    .await;
    assert_eq!(StatusCode::OK, res.status());

    // test schema
    let expected = "[[\"loki_table_name\",\"CREATE TABLE IF NOT EXISTS \\\"loki_table_name\\\" (\\n  \\\"greptime_timestamp\\\" TIMESTAMP(9) NOT NULL,\\n  \\\"line\\\" STRING NULL,\\n  \\\"structured_metadata\\\" JSON NULL,\\n  \\\"service\\\" STRING NULL,\\n  \\\"source\\\" STRING NULL,\\n  \\\"wadaxi\\\" STRING NULL,\\n  TIME INDEX (\\\"greptime_timestamp\\\"),\\n  PRIMARY KEY (\\\"service\\\", \\\"source\\\", \\\"wadaxi\\\")\\n)\\n\\nENGINE=mito\\nWITH(\\n  'comment' = 'Created on insertion',\\n  append_mode = 'true',\\n  'greptime.semantic.signal_type' = 'log',\\n  'greptime.semantic.source' = 'loki'\\n)\"]]";
    validate_data(
        "loki_pb_schema",
        &client,
        "show create table loki_table_name;",
        expected,
    )
    .await;

    // test content
    let expected = "[[1730976830000000000,\"this is a log message\",{\"key1\":\"value1\",\"key2\":\"value2\"},\"test\",\"integration\",\"do anything\"],[1730976831000000000,\"this is a log message 2\",{\"key3\":\"value3\"},\"test\",\"integration\",\"do anything\"],[1730976832000000000,\"this is a log message 2\",{},\"test\",\"integration\",\"do anything\"]]";
    validate_data(
        "loki_pb_content",
        &client,
        "select * from loki_table_name;",
        expected,
    )
    .await;

    // `structured_metadata` is a JSON column, whose SST encoding differs from its
    // memtable representation.
    flush_table(&client, "loki_table_name").await;
    validate_data(
        "loki_pb_content_after_flush",
        &client,
        "select * from loki_table_name;",
        expected,
    )
    .await;

    guard.remove_all().await;
}

pub async fn test_loki_pb_logs_with_pipeline(store_type: StorageType) {
    common_telemetry::init_default_ut_logging();
    let (app, mut guard) =
        setup_test_http_app_with_frontend(store_type, "test_loki_pb_logs_with_pipeline").await;

    let client = TestClient::new(app).await;

    let pipeline = r#"
processors:
  - epoch:
      field: greptime_timestamp
      resolution: ms
    "#;

    let res = client
        .post("/v1/pipelines/loki_pipe")
        .header("content-type", "application/x-yaml")
        .body(pipeline)
        .send()
        .await;
    assert_eq!(StatusCode::OK, res.status());

    // init loki request
    let req: PushRequest = PushRequest {
        streams: vec![StreamAdapter {
            labels: r#"{service="test",source="integration",wadaxi="do anything"}"#.to_string(),
            entries: vec![
                EntryAdapter {
                    timestamp: Some(Timestamp::from_str("2024-11-07T10:53:50").unwrap()),
                    line: "this is a log message".to_string(),
                    structured_metadata: vec![
                        LabelPairAdapter {
                            name: "key1".to_string(),
                            value: "value1".to_string(),
                        },
                        LabelPairAdapter {
                            name: "key2".to_string(),
                            value: "value2".to_string(),
                        },
                    ],
                    parsed: vec![],
                },
                EntryAdapter {
                    timestamp: Some(Timestamp::from_str("2024-11-07T10:53:51").unwrap()),
                    line: "this is a log message 2".to_string(),
                    structured_metadata: vec![LabelPairAdapter {
                        name: "key3".to_string(),
                        value: "value3".to_string(),
                    }],
                    parsed: vec![],
                },
                EntryAdapter {
                    timestamp: Some(Timestamp::from_str("2024-11-07T10:53:52").unwrap()),
                    line: "this is a log message 2".to_string(),
                    structured_metadata: vec![],
                    parsed: vec![],
                },
            ],
            hash: rand::random(),
        }],
    };
    let encode = req.encode_to_vec();
    let body = prom_store::snappy_compress(&encode).unwrap();

    // write to loki
    let res = send_req(
        &client,
        vec![
            (
                HeaderName::from_static("content-type"),
                HeaderValue::from_static("application/x-protobuf"),
            ),
            (
                HeaderName::from_static("content-encoding"),
                HeaderValue::from_static("snappy"),
            ),
            (
                HeaderName::from_static("accept-encoding"),
                HeaderValue::from_static("identity"),
            ),
            (
                HeaderName::from_static(GREPTIME_LOG_TABLE_NAME_HEADER_NAME),
                HeaderValue::from_static("loki_table_name"),
            ),
            (
                HeaderName::from_static(GREPTIME_PIPELINE_NAME_HEADER_NAME),
                HeaderValue::from_static("loki_pipe"),
            ),
        ],
        "/v1/loki/api/v1/push",
        body,
        false,
    )
    .await;
    assert_eq!(StatusCode::OK, res.status());

    // test schema
    // CREATE TABLE IF NOT EXISTS "loki_table_name" (
    //     "greptime_timestamp" TIMESTAMP(3) NOT NULL,
    //     "loki_label_service" STRING NULL,
    //     "loki_label_source" STRING NULL,
    //     "loki_label_wadaxi" STRING NULL,
    //     "loki_line" STRING NULL,
    //     "loki_metadata_key1" STRING NULL,
    //     "loki_metadata_key2" STRING NULL,
    //     "loki_metadata_key3" STRING NULL,
    //     TIME INDEX ("greptime_timestamp")
    //     )
    //   ENGINE=mito
    //   WITH(
    //     'comment' = 'Created on insertion',
    //     append_mode = 'true'
    //   )
    let expected = "[[\"loki_table_name\",\"CREATE TABLE IF NOT EXISTS \\\"loki_table_name\\\" (\\n  \\\"greptime_timestamp\\\" TIMESTAMP(3) NOT NULL,\\n  \\\"loki_label_service\\\" STRING NULL,\\n  \\\"loki_label_source\\\" STRING NULL,\\n  \\\"loki_label_wadaxi\\\" STRING NULL,\\n  \\\"loki_line\\\" STRING NULL,\\n  \\\"loki_metadata_key1\\\" STRING NULL,\\n  \\\"loki_metadata_key2\\\" STRING NULL,\\n  \\\"loki_metadata_key3\\\" STRING NULL,\\n  TIME INDEX (\\\"greptime_timestamp\\\")\\n)\\n\\nENGINE=mito\\nWITH(\\n  'comment' = 'Created on insertion',\\n  append_mode = 'true',\\n  'greptime.semantic.signal_type' = 'log',\\n  'greptime.semantic.source' = 'loki'\\n)\"]]";
    validate_data(
        "loki_pb_schema",
        &client,
        "show create table loki_table_name;",
        expected,
    )
    .await;

    // test content
    let expected = "[[1730976830000,\"test\",\"integration\",\"do anything\",\"this is a log message\",\"value1\",\"value2\",null],[1730976831000,\"test\",\"integration\",\"do anything\",\"this is a log message 2\",null,null,\"value3\"],[1730976832000,\"test\",\"integration\",\"do anything\",\"this is a log message 2\",null,null,null]]";
    validate_data(
        "loki_pb_content",
        &client,
        "select * from loki_table_name;",
        expected,
    )
    .await;

    guard.remove_all().await;
}

pub async fn test_loki_json_logs(store_type: StorageType) {
    common_telemetry::init_default_ut_logging();
    let (app, mut guard) =
        setup_test_http_app_with_frontend(store_type, "test_loki_json_logs").await;

    let client = TestClient::new(app).await;

    let body = r#"
{
  "streams": [
    {
      "stream": {
        "source": "test",
        "sender": "integration"
      },
      "values": [
          [ "1735901380059465984", "this is line one", {"key1":"value1","key2":"value2"}],
          [ "1735901398478897920", "this is line two", {"key3":"value3"}],
          [ "1735901398478897921", "this is line two updated"]
      ]
    }
  ]
}
    "#;

    let body = body.as_bytes().to_vec();

    // write plain to loki
    let res = send_req(
        &client,
        vec![
            (
                HeaderName::from_static("content-type"),
                HeaderValue::from_static("application/json"),
            ),
            (
                HeaderName::from_static(GREPTIME_LOG_TABLE_NAME_HEADER_NAME),
                HeaderValue::from_static("loki_table_name"),
            ),
        ],
        "/v1/loki/api/v1/push",
        body,
        false,
    )
    .await;
    assert_eq!(StatusCode::OK, res.status());

    // test schema
    let expected = "[[\"loki_table_name\",\"CREATE TABLE IF NOT EXISTS \\\"loki_table_name\\\" (\\n  \\\"greptime_timestamp\\\" TIMESTAMP(9) NOT NULL,\\n  \\\"line\\\" STRING NULL,\\n  \\\"structured_metadata\\\" JSON NULL,\\n  \\\"sender\\\" STRING NULL,\\n  \\\"source\\\" STRING NULL,\\n  TIME INDEX (\\\"greptime_timestamp\\\"),\\n  PRIMARY KEY (\\\"sender\\\", \\\"source\\\")\\n)\\n\\nENGINE=mito\\nWITH(\\n  'comment' = 'Created on insertion',\\n  append_mode = 'true',\\n  'greptime.semantic.signal_type' = 'log',\\n  'greptime.semantic.source' = 'loki'\\n)\"]]";
    validate_data(
        "loki_json_schema",
        &client,
        "show create table loki_table_name;",
        expected,
    )
    .await;

    // test content
    let expected = "[[1735901380059465984,\"this is line one\",{\"key1\":\"value1\",\"key2\":\"value2\"},\"integration\",\"test\"],[1735901398478897920,\"this is line two\",{\"key3\":\"value3\"},\"integration\",\"test\"],[1735901398478897921,\"this is line two updated\",{},\"integration\",\"test\"]]";
    validate_data(
        "loki_json_content",
        &client,
        "select * from loki_table_name;",
        expected,
    )
    .await;

    // `structured_metadata` is a JSON column, whose SST encoding differs from its
    // memtable representation.
    flush_table(&client, "loki_table_name").await;
    validate_data(
        "loki_json_content_after_flush",
        &client,
        "select * from loki_table_name;",
        expected,
    )
    .await;

    guard.remove_all().await;
}

pub async fn test_loki_json_logs_with_pipeline(store_type: StorageType) {
    common_telemetry::init_default_ut_logging();
    let (app, mut guard) =
        setup_test_http_app_with_frontend(store_type, "test_loki_json_logs_with_pipeline").await;

    let client = TestClient::new(app).await;

    let pipeline = r#"
processors:
  - epoch:
      field: greptime_timestamp
      resolution: ms
    "#;

    let res = client
        .post("/v1/pipelines/loki_pipe")
        .header("content-type", "application/x-yaml")
        .body(pipeline)
        .send()
        .await;
    assert_eq!(StatusCode::OK, res.status());

    let body = r#"
{
  "streams": [
    {
      "stream": {
        "source": "test",
        "sender": "integration"
      },
      "values": [
          [ "1735901380059465984", "this is line one", {"key1":"value1","key2":"value2"}],
          [ "1735901398478897920", "this is line two", {"key3":"value3"}],
          [ "1735901398478897921", "this is line two updated"]
      ]
    }
  ]
}
    "#;

    let body = body.as_bytes().to_vec();

    // write plain to loki
    let res = send_req(
        &client,
        vec![
            (
                HeaderName::from_static("content-type"),
                HeaderValue::from_static("application/json"),
            ),
            (
                HeaderName::from_static(GREPTIME_LOG_TABLE_NAME_HEADER_NAME),
                HeaderValue::from_static("loki_table_name"),
            ),
            (
                HeaderName::from_static(GREPTIME_PIPELINE_NAME_HEADER_NAME),
                HeaderValue::from_static("loki_pipe"),
            ),
        ],
        "/v1/loki/api/v1/push",
        body,
        false,
    )
    .await;
    assert_eq!(StatusCode::OK, res.status());

    // test schema
    // CREATE TABLE IF NOT EXISTS "loki_table_name" (
    //     "greptime_timestamp" TIMESTAMP(3) NOT NULL,
    //     "loki_label_sender" STRING NULL,
    //     "loki_label_source" STRING NULL,
    //     "loki_line" STRING NULL,
    //     "loki_metadata_key1" STRING NULL,
    //     "loki_metadata_key2" STRING NULL,
    //     "loki_metadata_key3" STRING NULL,
    //     TIME INDEX ("greptime_timestamp")
    //     )
    //   ENGINE=mito
    //   WITH(
    //     'comment' = 'Created on insertion',
    //     append_mode = 'true'
    //   )
    let expected = "[[\"loki_table_name\",\"CREATE TABLE IF NOT EXISTS \\\"loki_table_name\\\" (\\n  \\\"greptime_timestamp\\\" TIMESTAMP(3) NOT NULL,\\n  \\\"loki_label_sender\\\" STRING NULL,\\n  \\\"loki_label_source\\\" STRING NULL,\\n  \\\"loki_line\\\" STRING NULL,\\n  \\\"loki_metadata_key1\\\" STRING NULL,\\n  \\\"loki_metadata_key2\\\" STRING NULL,\\n  \\\"loki_metadata_key3\\\" STRING NULL,\\n  TIME INDEX (\\\"greptime_timestamp\\\")\\n)\\n\\nENGINE=mito\\nWITH(\\n  'comment' = 'Created on insertion',\\n  append_mode = 'true',\\n  'greptime.semantic.signal_type' = 'log',\\n  'greptime.semantic.source' = 'loki'\\n)\"]]";
    validate_data(
        "loki_json_schema",
        &client,
        "show create table loki_table_name;",
        expected,
    )
    .await;

    // test content
    let expected = "[[1735901380059,\"integration\",\"test\",\"this is line one\",\"value1\",\"value2\",null],[1735901398478,\"integration\",\"test\",\"this is line two updated\",null,null,null],[1735901398478,\"integration\",\"test\",\"this is line two\",null,null,\"value3\"]]";
    validate_data(
        "loki_json_content",
        &client,
        "select * from loki_table_name;",
        expected,
    )
    .await;

    guard.remove_all().await;
}

#[apply(both_deployment_cases)]
async fn test_elasticsearch_skip_wal(distributed: bool) {
    let cases = vec![HttpWalCase::new(
        "Elasticsearch",
        "/v1/elasticsearch/_bulk",
        "application/json",
        "{\"create\":{\"_index\":\"wal_elastic\"}}\n{\"message\":\"wal test\"}\n",
    )];
    check_http_skip_wal("elasticsearch", &cases, distributed).await;
}

pub async fn test_elasticsearch_logs(store_type: StorageType) {
    common_telemetry::init_default_ut_logging();
    let (app, mut guard) =
        setup_test_http_app_with_frontend(store_type, "test_elasticsearch_logs").await;

    let client = TestClient::new(app).await;

    // The 7.x Java client parses the root response before its first request; the 8.x Java
    // client parses it in `info()`.
    let res = client.get("/v1/elasticsearch/").send().await;
    assert_eq!(StatusCode::OK, res.status());
    assert_eq!(
        res.headers().get("x-elastic-product").unwrap(),
        "Elasticsearch"
    );
    let root = res.json::<Value>().await;
    assert_eq!(root["tagline"], "You Know, for Search");
    assert_eq!(root["version"]["build_flavor"], "default");
    for field in ["name", "cluster_name", "cluster_uuid"] {
        assert!(root[field].is_string(), "{field}");
    }
    for field in [
        "number",
        "build_type",
        "build_hash",
        "build_date",
        "lucene_version",
        "minimum_wire_compatibility_version",
        "minimum_index_compatibility_version",
    ] {
        assert!(root["version"][field].is_string(), "version.{field}");
    }
    assert!(root["version"]["build_snapshot"].is_boolean());

    let body = r#"
        {"create":{"_index":"test","_id":"1"}}
        {"foo":"foo_value1", "bar":"value1"}
        {"create":{"_index":"test","_id":"2"}}
        {"foo":"foo_value2","bar":"value2"}
    "#;

    let res = send_req(
        &client,
        vec![(
            HeaderName::from_static("content-type"),
            HeaderValue::from_static("application/json"),
        )],
        "/v1/elasticsearch/_bulk",
        body.as_bytes().to_vec(),
        false,
    )
    .await;

    assert_eq!(StatusCode::OK, res.status());

    let expected = "[[\"foo_value1\",\"value1\"],[\"foo_value2\",\"value2\"]]";

    validate_data(
        "test_elasticsearch_logs",
        &client,
        "select foo, bar from test;",
        expected,
    )
    .await;

    guard.remove_all().await;
}

pub async fn test_elasticsearch_logs_with_index(store_type: StorageType) {
    common_telemetry::init_default_ut_logging();
    let (app, mut guard) =
        setup_test_http_app_with_frontend(store_type, "test_elasticsearch_logs_with_index").await;

    let client = TestClient::new(app).await;

    // It will write to test_index1 and test_index2(specified in the path).
    let body = r#"
        {"create":{"_index":"test_index1","_id":"1"}}
        {"foo":"foo_value1", "bar":"value1"}
        {"create":{"_id":"2"}}
        {"foo":"foo_value2","bar":"value2"}
    "#;

    let res = send_req(
        &client,
        vec![(
            HeaderName::from_static("content-type"),
            HeaderValue::from_static("application/json"),
        )],
        "/v1/elasticsearch/test_index2/_bulk",
        body.as_bytes().to_vec(),
        false,
    )
    .await;

    assert_eq!(StatusCode::OK, res.status());

    // test content of test_index1
    let expected = "[[\"foo_value1\",\"value1\"]]";
    validate_data(
        "test_elasticsearch_logs_with_index",
        &client,
        "select foo, bar from test_index1;",
        expected,
    )
    .await;

    // test content of test_index2
    let expected = "[[\"foo_value2\",\"value2\"]]";
    validate_data(
        "test_elasticsearch_logs_with_index_2",
        &client,
        "select foo, bar from test_index2;",
        expected,
    )
    .await;

    guard.remove_all().await;
}

pub async fn test_elasticsearch_logs_with_new_field(store_type: StorageType) {
    common_telemetry::init_default_ut_logging();
    let (app, mut guard) =
        setup_test_http_app_with_frontend(store_type, "test_elasticsearch_logs_with_new_field")
            .await;

    let client = TestClient::new(app).await;

    // Every document is its own insert request. The first one creates the table,
    // the third one needs a column that table lacks.
    let body = r#"
        {"create":{"_index":"es_new_field"}}
        {"a":"1"}
        {"create":{"_index":"es_new_field"}}
        {"a":"2"}
        {"create":{"_index":"es_new_field"}}
        {"b":"3"}
        {"create":{"_index":"es_new_field"}}
        {"a":"4"}
    "#;

    let res = send_req(
        &client,
        vec![(
            HeaderName::from_static("content-type"),
            HeaderValue::from_static("application/json"),
        )],
        "/v1/elasticsearch/_bulk",
        body.as_bytes().to_vec(),
        false,
    )
    .await;

    assert_eq!(StatusCode::OK, res.status());
    let response: Value = serde_json::from_str(&res.text().await).unwrap();
    assert_eq!(response["errors"], json!(false));
    for item in response["items"].as_array().unwrap() {
        assert_eq!(item["create"]["_index"], json!("es_new_field"), "{item}");
        assert_eq!(item["create"]["status"], json!(201), "{item}");
    }
    assert_eq!(response["items"].as_array().unwrap().len(), 4);

    let expected = r#"[["1",null],["2",null],[null,"3"],["4",null]]"#;
    validate_data(
        "test_elasticsearch_logs_with_new_field",
        &client,
        "select a, b from es_new_field order by coalesce(a, b);",
        expected,
    )
    .await;

    guard.remove_all().await;
}

pub async fn test_elasticsearch_custom_time_index(store_type: StorageType) {
    common_telemetry::init_default_ut_logging();
    let (app, mut guard) =
        setup_test_http_app_with_frontend(store_type, "test_elasticsearch_custom_time_index").await;

    let client = TestClient::new(app).await;

    let body = r#"
        {"create":{"_index":"es_event_time"}}
        {"@timestamp":"2001-09-09T01:46:40.000Z","msg":"old"}
        {"create":{"_index":"es_event_time"}}
        {"@timestamp":"2041-01-01T00:00:00.123Z","msg":"future"}
    "#;

    let res = send_req(
        &client,
        vec![(
            HeaderName::from_static("content-type"),
            HeaderValue::from_static("application/json"),
        )],
        "/v1/elasticsearch/_bulk?custom_time_index=%40timestamp%3Bdatestr%3B%25%2B",
        body.as_bytes().to_vec(),
        false,
    )
    .await;

    assert_eq!(StatusCode::OK, res.status());
    let response: Value = serde_json::from_str(&res.text().await).unwrap();
    assert_eq!(response["errors"], json!(false));

    let expected = r#"[[1000000000000000000,"old"],[2240611200123000000,"future"]]"#;
    validate_data(
        "test_elasticsearch_custom_time_index",
        &client,
        "select \"@timestamp\", msg from es_event_time order by 1;",
        expected,
    )
    .await;

    // A table created from a document without `@timestamp` keeps `greptime_timestamp` as
    // its time index, and a later `@timestamp` becomes a string column; writing to it with
    // the parameter must report the failure.
    let old = r#"
        {"create":{"_index":"es_ingest_time"}}
        {"msg":"first"}
        {"create":{"_index":"es_ingest_time"}}
        {"@timestamp":"2001-09-09T01:46:40.000Z","msg":"old"}
    "#;
    let headers = || {
        vec![(
            HeaderName::from_static("content-type"),
            HeaderValue::from_static("application/json"),
        )]
    };
    let res = send_req(
        &client,
        headers(),
        "/v1/elasticsearch/_bulk",
        old.as_bytes().to_vec(),
        false,
    )
    .await;
    assert_eq!(StatusCode::OK, res.status());
    let res = send_req(
        &client,
        headers(),
        "/v1/elasticsearch/_bulk?custom_time_index=%40timestamp%3Bdatestr%3B%25%2B",
        old.as_bytes().to_vec(),
        false,
    )
    .await;
    assert_eq!(StatusCode::BAD_REQUEST, res.status());
    let response: Value = serde_json::from_str(&res.text().await).unwrap();
    assert_eq!(response["errors"], json!(true), "{response}");

    let bad_time = r#"
        {"create":{"_index":"es_event_time"}}
        {"@timestamp":"not a date","msg":"bad"}
    "#;
    let res = send_req(
        &client,
        headers(),
        "/v1/elasticsearch/_bulk?custom_time_index=%40timestamp%3Bdatestr%3B%25%2B",
        bad_time.as_bytes().to_vec(),
        false,
    )
    .await;
    assert_eq!(StatusCode::BAD_REQUEST, res.status());

    // With `msg_field`, the time field is read from the JSON the message holds.
    let wrapped = r#"
        {"create":{"_index":"es_wrapped_time"}}
        {"message":"{\"@timestamp\":\"2001-09-09T01:46:40.000Z\",\"msg\":\"wrapped\"}"}
    "#;
    let res = send_req(
        &client,
        headers(),
        "/v1/elasticsearch/_bulk?msg_field=message&custom_time_index=%40timestamp%3Bdatestr%3B%25%2B",
        wrapped.as_bytes().to_vec(),
        false,
    )
    .await;
    assert_eq!(StatusCode::OK, res.status());
    validate_data(
        "test_elasticsearch_custom_time_index_msg_field",
        &client,
        "select \"@timestamp\", msg from es_wrapped_time;",
        r#"[[1000000000000000000,"wrapped"]]"#,
    )
    .await;

    guard.remove_all().await;
}

pub async fn test_elasticsearch_pipeline_version(store_type: StorageType) {
    common_telemetry::init_default_ut_logging();
    let (app, mut guard) =
        setup_test_http_app_with_frontend(store_type, "test_elasticsearch_pipeline_version").await;

    let client = TestClient::new(app).await;

    // Create version 1 of the pipeline: it renames `name` to `name_v1`.
    let pipeline_v1 = r#"
processors:
  - date:
      field: ts
      formats:
        - "%Y-%m-%dT%H:%M:%S%.fZ"
transform:
  - field: name, name_v1
    type: string
  - field: ts
    type: time
    index: timestamp
"#;
    let res = client
        .post("/v1/pipelines/esv")
        .header("Content-Type", "application/x-yaml")
        .body(pipeline_v1)
        .send()
        .await;
    assert_eq!(res.status(), StatusCode::OK);
    let content: Value = serde_json::from_str(&res.text().await).unwrap();
    let version_v1 = content
        .get("pipelines")
        .unwrap()
        .as_array()
        .unwrap()
        .first()
        .unwrap()
        .get("version")
        .unwrap()
        .as_str()
        .unwrap()
        .to_string();

    // Create version 2: it renames `name` to `name_v2` instead.
    let res = client
        .post("/v1/pipelines/esv")
        .header("Content-Type", "application/x-yaml")
        .body(pipeline_v1.replace("name_v1", "name_v2"))
        .send()
        .await;
    assert_eq!(res.status(), StatusCode::OK);
    let content: Value = serde_json::from_str(&res.text().await).unwrap();
    let version_v2 = content
        .get("pipelines")
        .unwrap()
        .as_array()
        .unwrap()
        .first()
        .unwrap()
        .get("version")
        .unwrap()
        .as_str()
        .unwrap()
        .to_string();

    let bulk_body = |index: &str| {
        format!(
            "{{\"create\":{{\"_index\":\"{index}\"}}}}\n{{\"name\":\"alice\",\"ts\":\"2024-01-01T00:00:00.000Z\"}}\n"
        )
    };

    // 1. Select version 1 with the `x-greptime-pipeline-version` header.
    let res = send_req(
        &client,
        vec![
            (
                HeaderName::from_static("content-type"),
                HeaderValue::from_static("application/json"),
            ),
            (
                HeaderName::from_static("x-greptime-pipeline-version"),
                HeaderValue::from_str(&version_v1).unwrap(),
            ),
        ],
        "/v1/elasticsearch/_bulk?pipeline_name=esv",
        bulk_body("es_hdr").into_bytes(),
        false,
    )
    .await;
    assert_eq!(StatusCode::OK, res.status());

    validate_data(
        "es_pipeline_version_header",
        &client,
        "select name_v1 from es_hdr;",
        "[[\"alice\"]]",
    )
    .await;

    // 2. Select version 1 with the `version` query parameter.
    let encoded_version: String =
        url::form_urlencoded::byte_serialize(version_v1.as_bytes()).collect();
    let res = send_req(
        &client,
        vec![(
            HeaderName::from_static("content-type"),
            HeaderValue::from_static("application/json"),
        )],
        &format!("/v1/elasticsearch/_bulk?pipeline_name=esv&version={encoded_version}"),
        bulk_body("es_url").into_bytes(),
        false,
    )
    .await;
    assert_eq!(StatusCode::OK, res.status());

    validate_data(
        "es_pipeline_version_url_param",
        &client,
        "select name_v1 from es_url;",
        "[[\"alice\"]]",
    )
    .await;

    // 3. Without a version, the latest version (2) is used.
    let res = send_req(
        &client,
        vec![(
            HeaderName::from_static("content-type"),
            HeaderValue::from_static("application/json"),
        )],
        "/v1/elasticsearch/_bulk?pipeline_name=esv",
        bulk_body("es_latest").into_bytes(),
        false,
    )
    .await;
    assert_eq!(StatusCode::OK, res.status());

    validate_data(
        "es_pipeline_version_latest",
        &client,
        "select name_v2 from es_latest;",
        "[[\"alice\"]]",
    )
    .await;

    // 4. An invalid version is rejected with HTTP 400, and the bulk item carries the
    // same HTTP status so Elasticsearch clients do not see an internal status code.
    let res = send_req(
        &client,
        vec![(
            HeaderName::from_static("content-type"),
            HeaderValue::from_static("application/json"),
        )],
        "/v1/elasticsearch/_bulk?pipeline_name=esv&version=not-a-timestamp",
        bulk_body("es_invalid_version").into_bytes(),
        false,
    )
    .await;
    assert_eq!(StatusCode::BAD_REQUEST, res.status());
    let content: Value = serde_json::from_str(&res.text().await).unwrap();
    assert_eq!(content["errors"], json!(true));
    assert_eq!(content["items"][0]["create"]["status"], json!(400));

    // 5. The query parameter takes precedence over a conflicting header: the header
    // selects version 1 while the URL selects version 2, so `name_v2` must be written.
    let encoded_version_v2: String =
        url::form_urlencoded::byte_serialize(version_v2.as_bytes()).collect();
    let res = send_req(
        &client,
        vec![
            (
                HeaderName::from_static("content-type"),
                HeaderValue::from_static("application/json"),
            ),
            (
                HeaderName::from_static("x-greptime-pipeline-version"),
                HeaderValue::from_str(&version_v1).unwrap(),
            ),
        ],
        &format!("/v1/elasticsearch/_bulk?pipeline_name=esv&version={encoded_version_v2}"),
        bulk_body("es_precedence").into_bytes(),
        false,
    )
    .await;
    assert_eq!(StatusCode::OK, res.status());

    validate_data(
        "es_pipeline_version_precedence",
        &client,
        "select name_v2 from es_precedence;",
        "[[\"alice\"]]",
    )
    .await;

    guard.remove_all().await;
}

pub async fn test_elasticsearch_ids(store_type: StorageType) {
    common_telemetry::init_default_ut_logging();
    let (app, mut guard) =
        setup_test_http_app_with_frontend(store_type, "test_elasticsearch_ids").await;

    let client = TestClient::new(app).await;
    let bulk = |body: &'static str| {
        send_req(
            &client,
            vec![(
                HeaderName::from_static("content-type"),
                HeaderValue::from_static("application/json"),
            )],
            "/v1/elasticsearch/_bulk",
            body.as_bytes().to_vec(),
            false,
        )
    };

    // The table is created without an `_id` column; the next request adds it.
    let res = bulk(
        r#"
        {"create":{"_index":"es_ids"}}
        {"msg":"a"}
    "#,
    )
    .await;
    assert_eq!(StatusCode::OK, res.status());

    let res = bulk(
        r#"
        {"index":{"_index":"es_ids","_id":"1"}}
        {"msg":"b"}
        {"create":{"_index":"es_ids","_id":"1"}}
        {"msg":"c"}
        {"index":{"_index":"es_ids","_id":"9"}}
        {"_id":"x","msg":"d"}
    "#,
    )
    .await;
    assert_eq!(StatusCode::OK, res.status());
    let response: Value = serde_json::from_str(&res.text().await).unwrap();
    assert_eq!(response["errors"], json!(true));
    for (i, action) in [(0, "index"), (1, "create")] {
        let item = &response["items"][i][action];
        assert_eq!(item["_index"], json!("es_ids"), "{item}");
        assert_eq!(item["_id"], json!("1"), "{item}");
        assert_eq!(item["status"], json!(201), "{item}");
    }
    assert_eq!(response["items"][2]["index"]["status"], json!(400));
    assert_eq!(
        response["items"][2]["index"]["error"]["type"],
        json!("document_parsing_exception")
    );

    // Writes append: the second `1` does not replace the first, and the rejected document
    // is not stored.
    validate_data(
        "test_elasticsearch_ids",
        &client,
        "select \"_id\", msg from es_ids order by msg;",
        r#"[[null,"a"],["1","b"],["1","c"]]"#,
    )
    .await;

    guard.remove_all().await;
}

pub async fn test_elasticsearch_v2_pipeline_flatten(store_type: StorageType) {
    common_telemetry::init_default_ut_logging();
    let (app, mut guard) =
        setup_test_http_app_with_frontend(store_type, "test_elasticsearch_v2_pipeline_flatten")
            .await;

    let client = TestClient::new(app).await;

    let date = r#"
version: 2
processors:
  - date:
      field: "@timestamp"
      formats:
        - "%Y-%m-%dT%H:%M:%S%.fZ"
"#;
    let with_transform = format!(
        r#"{date}transform:
  - field: "@timestamp"
    type: time, ms
    index: timestamp
"#
    );
    for (name, pipeline) in [("es_v2", with_transform.as_str()), ("es_auto", date)] {
        let res = client
            .post(&format!("/v1/pipelines/{name}"))
            .header("Content-Type", "application/x-yaml")
            .body(pipeline.to_string())
            .send()
            .await;
        assert_eq!(res.status(), StatusCode::OK, "{name}");
    }

    for name in ["es_v2", "es_auto"] {
        let body = format!(
            "{{\"create\":{{\"_index\":\"{name}\",\"_id\":\"1\"}}}}\n{{\"@timestamp\":\"2024-01-01T00:00:00.000Z\",\"host\":{{\"name\":\"web-1\"}},\"msg\":\"hi\"}}\n"
        );
        let res = send_req(
            &client,
            vec![(
                HeaderName::from_static("content-type"),
                HeaderValue::from_static("application/json"),
            )],
            &format!("/v1/elasticsearch/_bulk?pipeline_name={name}"),
            body.into_bytes(),
            false,
        )
        .await;
        assert_eq!(StatusCode::OK, res.status(), "{name}");
        let response: Value = serde_json::from_str(&res.text().await).unwrap();
        assert_eq!(response["errors"], json!(false), "{response}");
    }

    validate_data(
        "test_elasticsearch_v2_pipeline_flatten",
        &client,
        "select \"@timestamp\", \"host.name\", msg, \"_id\" from es_v2;",
        r#"[[1704067200000,"web-1","hi","1"]]"#,
    )
    .await;
    validate_data(
        "test_elasticsearch_auto_transform_flatten",
        &client,
        "select to_unixtime(\"@timestamp\"), \"host.name\", msg, \"_id\" from es_auto;",
        r#"[[1704067200,"web-1","hi","1"]]"#,
    )
    .await;

    guard.remove_all().await;
}

pub async fn test_elasticsearch_bulk_failures(store_type: StorageType) {
    common_telemetry::init_default_ut_logging();
    let (app, mut guard) =
        setup_test_http_app_with_frontend(store_type, "test_elasticsearch_bulk_failures").await;

    let client = TestClient::new(app).await;
    let bulk = |path: &'static str, pipeline_params: Option<&'static str>, body: &'static str| {
        let mut req = client
            .post(&format!("/v1/elasticsearch/_bulk{path}"))
            .header("content-type", "application/json");
        if let Some(params) = pipeline_params {
            req = req.header("x-greptime-pipeline-params", params);
        }
        req.body(body).send()
    };
    let sql = |sql: &'static str| client.get(&format!("/v1/sql?sql={sql}")).send();
    let items = |response: &Value| {
        response["items"]
            .as_array()
            .unwrap()
            .iter()
            .map(|item| {
                let (action, body) = item.as_object().unwrap().iter().next().unwrap();
                (
                    action.clone(),
                    body["status"].as_u64().unwrap(),
                    body["error"]["type"].as_str().unwrap_or("").to_string(),
                )
            })
            .collect::<Vec<_>>()
    };
    let item =
        |action: &str, status: u64, error: &str| (action.to_string(), status, error.to_string());

    // An index that cannot be a table name fails alone; the other documents are written.
    let res = bulk(
        "",
        None,
        r#"
        {"create":{"_index":".hidden"}}
        {"msg":"a"}
        {"create":{"_index":"logs*"}}
        {"msg":"a"}
        {"create":{"_index":"1logs"}}
        {"msg":"a"}
        {"create":{"_index":"Es_Bulk_Upper"}}
        {"msg":"a"}
        {"create":{"_index":"es_bulk_ok"}}
        {"msg":"b"}
    "#,
    )
    .await;
    assert_eq!(res.status(), StatusCode::OK);
    let response: Value = serde_json::from_str(&res.text().await).unwrap();
    assert_eq!(response["errors"], json!(true));
    assert_eq!(
        items(&response),
        vec![
            item("create", 400, "invalid_index_name_exception"),
            item("create", 400, "invalid_index_name_exception"),
            item("create", 400, "invalid_index_name_exception"),
            // Uppercase names stay accepted, as before.
            item("create", 201, ""),
            item("create", 201, ""),
        ]
    );
    // `PUT /<index>` applies the same rule.
    for index in [".hidden", "logs%2A", "1logs"] {
        let res = client
            .put(&format!("/v1/elasticsearch/{index}"))
            .header("content-type", "application/json")
            .body("{}")
            .send()
            .await;
        assert_eq!(res.status(), StatusCode::BAD_REQUEST, "{index}");
    }

    // Values are coerced to the types of existing columns; a value that does not fit
    // fails its document, and so does a field set twice through dotted and nested keys.
    assert_eq!(
        sql("create table es_bulk_types (greptime_timestamp timestamp(9) time index, val double, cnt int, f float)")
            .await
            .status(),
        StatusCode::OK
    );
    let res = bulk(
        "",
        None,
        r#"
        {"index":{"_index":"es_bulk_types","_id":"1"}}
        {"val":1,"cnt":5}
        {"index":{"_index":"es_bulk_types","_id":"2"}}
        {"val":"abc","cnt":6}
        {"index":{"_index":"es_bulk_types","_id":"3"}}
        {"val":2.5,"cnt":"7"}
        {"index":{"_index":"es_bulk_types","_id":"4"}}
        {"val":3,"cnt":4294967296}
        {"index":{"_index":"es_bulk_types","_id":"5"}}
        {"f":1e40}
        {"index":{"_index":"es_bulk_types","_id":"6"}}
        {"val":"1e999"}
        {"create":{"_index":"es_bulk_ok"}}
        {"host":{"name":"a"},"host.name":"b"}
        {"create":{"_index":"es_bulk_ok"}}
        {"msg":"c"}
    "#,
    )
    .await;
    assert_eq!(res.status(), StatusCode::OK);
    let response: Value = serde_json::from_str(&res.text().await).unwrap();
    assert_eq!(
        items(&response),
        vec![
            item("index", 201, ""),
            item("index", 400, "document_parsing_exception"),
            item("index", 201, ""),
            item("index", 400, "document_parsing_exception"),
            item("index", 400, "document_parsing_exception"),
            item("index", 400, "document_parsing_exception"),
            item("create", 400, "illegal_argument_exception"),
            item("create", 201, ""),
        ]
    );
    // `_id` values are strings: an existing numeric `_id` column fails the document instead
    // of turning "001" and "1" into the same number.
    assert_eq!(
        sql("create table es_bulk_num_id (greptime_timestamp timestamp(9) time index, \"_id\" bigint)")
            .await
            .status(),
        StatusCode::OK
    );
    let res = bulk(
        "",
        None,
        r#"
        {"index":{"_index":"es_bulk_num_id","_id":"001"}}
        {"msg":"x"}
        {"create":{"_index":"es_bulk_ok"}}
        {"msg":"c2"}
    "#,
    )
    .await;
    assert_eq!(res.status(), StatusCode::OK);
    let response: Value = serde_json::from_str(&res.text().await).unwrap();
    assert_eq!(
        items(&response),
        vec![
            item("index", 400, "document_parsing_exception"),
            item("create", 201, ""),
        ]
    );
    validate_data(
        "test_elasticsearch_bulk_failures_num_id",
        &client,
        "select count(*) from es_bulk_num_id;",
        "[[0]]",
    )
    .await;
    validate_data(
        "test_elasticsearch_bulk_failures_types",
        &client,
        "select \"_id\", val, cnt from es_bulk_types order by \"_id\";",
        r#"[["1",1.0,5],["3",2.5,7]]"#,
    )
    .await;
    validate_data(
        "test_elasticsearch_bulk_failures_ok",
        &client,
        "select msg from es_bulk_ok order by msg;",
        r#"[["b"],["c"],["c2"]]"#,
    )
    .await;

    // Each table and option group is written on its own: a table whose write fails
    // fails its documents only.
    assert_eq!(
        sql("create table es_bulk_not_null (greptime_timestamp timestamp(9) time index, req string not null)")
            .await
            .status(),
        StatusCode::OK
    );
    let res = bulk(
        "",
        None,
        r#"
        {"create":{"_index":"es_bulk_not_null"}}
        {"other":"x"}
        {"create":{"_index":"es_bulk_not_null"}}
        {"req":"ok","other":"z"}
        {"create":{"_index":"es_bulk_ok"}}
        {"msg":"d"}
        {"create":{"_index":"es_bulk_ok"}}
        {"msg":"e","greptime_ttl":"7d"}
    "#,
    )
    .await;
    assert_eq!(res.status(), StatusCode::OK);
    let response: Value = serde_json::from_str(&res.text().await).unwrap();
    let statuses = items(&response);
    assert_ne!(statuses[0].1, 201, "{response}");
    // A document that leaves out a `NOT NULL` column is written apart from one that has
    // it, so the valid document is written.
    assert_eq!(statuses[1], item("create", 201, ""), "{response}");
    assert_eq!(
        &statuses[2..],
        &[item("create", 201, ""), item("create", 201, "")]
    );
    validate_data(
        "test_elasticsearch_bulk_failures_groups",
        &client,
        "select msg from es_bulk_ok order by msg;",
        r#"[["b"],["c"],["c2"],["d"],["e"]]"#,
    )
    .await;
    validate_data(
        "test_elasticsearch_bulk_failures_not_null",
        &client,
        "select count(*) from es_bulk_not_null;",
        "[[1]]",
    )
    .await;

    // Leaving out a column with a default writes the default, in either order of documents
    // and alone, also for `NOT NULL` columns.
    let res = sql("create table es_bulk_default (greptime_timestamp timestamp(9) time index, msg string, origin string default 'sdk', sev string not null default 'info')").await;
    assert_eq!(res.status(), StatusCode::OK, "{}", res.text().await);
    for body in [
        r#"
        {"create":{"_index":"es_bulk_default"}}
        {"msg":"a"}
        {"create":{"_index":"es_bulk_default"}}
        {"msg":"b","origin":"agent","sev":"warn"}
    "#,
        r#"
        {"create":{"_index":"es_bulk_default"}}
        {"msg":"c","origin":"agent","sev":"warn"}
        {"create":{"_index":"es_bulk_default"}}
        {"msg":"d"}
    "#,
        r#"
        {"create":{"_index":"es_bulk_default"}}
        {"msg":"e"}
    "#,
    ] {
        let res = bulk("", None, body).await;
        assert_eq!(res.status(), StatusCode::OK);
        let response: Value = serde_json::from_str(&res.text().await).unwrap();
        assert_eq!(response["errors"], json!(false), "{response}");
    }
    validate_data(
        "test_elasticsearch_bulk_failures_default",
        &client,
        "select msg, origin, sev from es_bulk_default order by msg;",
        r#"[["a","sdk","info"],["b","agent","warn"],["c","agent","warn"],["d","sdk","info"],["e","sdk","info"]]"#,
    )
    .await;

    // Documents that leave out different defaulted columns keep their order, so a
    // last-row table keeps the last document of each row.
    let res = sql(r#"create table es_bulk_order ("@timestamp" timestamp(3) time index, msg string, origin string default 'sdk')"#).await;
    assert_eq!(res.status(), StatusCode::OK, "{}", res.text().await);
    let res = bulk(
        "",
        None,
        r#"
        {"index":{"_index":"es_bulk_order"}}
        {"@timestamp":1704067200000,"msg":"a1"}
        {"index":{"_index":"es_bulk_order"}}
        {"@timestamp":1704067200000,"msg":"b1","origin":"agent"}
        {"index":{"_index":"es_bulk_order"}}
        {"@timestamp":1704067201000,"msg":"b2","origin":"agent"}
        {"index":{"_index":"es_bulk_order"}}
        {"@timestamp":1704067201000,"msg":"a2"}
    "#,
    )
    .await;
    assert_eq!(res.status(), StatusCode::OK);
    let response: Value = serde_json::from_str(&res.text().await).unwrap();
    assert_eq!(response["errors"], json!(false), "{response}");
    validate_data(
        "test_elasticsearch_bulk_failures_order",
        &client,
        r#"select msg, origin from es_bulk_order order by "@timestamp";"#,
        r#"[["b1","agent"],["a2","sdk"]]"#,
    )
    .await;

    // A document with other options in between does not let a later one jump ahead.
    let res = bulk(
        "",
        None,
        r#"
        {"index":{"_index":"es_bulk_order"}}
        {"@timestamp":1704067202000,"msg":"a1"}
        {"index":{"_index":"es_bulk_order"}}
        {"@timestamp":1704067202000,"msg":"b","greptime_auto_create_table":"true"}
        {"index":{"_index":"es_bulk_order"}}
        {"@timestamp":1704067202000,"msg":"a2"}
    "#,
    )
    .await;
    assert_eq!(res.status(), StatusCode::OK);
    let response: Value = serde_json::from_str(&res.text().await).unwrap();
    assert_eq!(response["errors"], json!(false), "{response}");
    validate_data(
        "test_elasticsearch_bulk_failures_order_options",
        &client,
        r#"select msg from es_bulk_order where "@timestamp" = 1704067202000;"#,
        r#"[["a2"]]"#,
    )
    .await;

    // Same-shaped documents around another batch get their own results: the first finds
    // no table, the second creates it, the third writes to it.
    let res = bulk(
        "",
        None,
        r#"
        {"create":{"_index":"es_bulk_split"}}
        {"msg":"x","greptime_auto_create_table":"false"}
        {"create":{"_index":"es_bulk_split"}}
        {"msg":"y"}
        {"create":{"_index":"es_bulk_split"}}
        {"msg":"z","greptime_auto_create_table":"false"}
    "#,
    )
    .await;
    assert_eq!(res.status(), StatusCode::OK);
    let response: Value = serde_json::from_str(&res.text().await).unwrap();
    let statuses: Vec<u64> = items(&response)
        .iter()
        .map(|(_, status, _)| *status)
        .collect();
    assert_eq!(statuses[1..], [201, 201], "{response}");
    assert_ne!(statuses[0], 201, "{response}");
    validate_data(
        "test_elasticsearch_bulk_failures_split",
        &client,
        "select msg from es_bulk_split order by msg;",
        r#"[["y"],["z"]]"#,
    )
    .await;

    // A request none of whose documents was written answers with the failure's status.
    let res = bulk(
        "",
        None,
        r#"
        {"create":{"_index":"es_bulk_not_null"}}
        {"other":"y"}
    "#,
    )
    .await;
    let status = res.status().as_u16();
    assert_ne!(status, 200);
    let response: Value = serde_json::from_str(&res.text().await).unwrap();
    assert_eq!(items(&response)[0].1, status as u64);

    // An action without a document fails the request before anything is written.
    for body in [
        "{\"create\":{\"_index\":\"es_bulk_dangling\"}}\n",
        "{\"create\":{\"_index\":\"es_bulk_dangling\"}}\n{\"msg\":\"a\"}\n{\"create\":{\"_index\":\"es_bulk_dangling\"}}\n",
    ] {
        let res = bulk("", None, body).await;
        assert_eq!(res.status(), StatusCode::BAD_REQUEST, "{body}");
    }
    let res = client
        .head("/v1/elasticsearch/es_bulk_dangling")
        .send()
        .await;
    assert_eq!(res.status(), StatusCode::NOT_FOUND);

    // A document the pipeline drops is a `noop`, like Elasticsearch's `drop` processor;
    // one it fails to process is a failed item even with `skip_error`.
    let pipeline = r#"
processors:
  - filter:
      field: level
      targets:
        - debug
  - date:
      field: time
      formats:
        - "%Y-%m-%dT%H:%M:%SZ"
transform:
  - field: level
    type: string
  - field: time
    type: time
    index: timestamp
"#;
    let res = client
        .post("/v1/pipelines/es_bulk_drop")
        .header("content-type", "application/x-yaml")
        .body(pipeline)
        .send()
        .await;
    assert_eq!(res.status(), StatusCode::OK);
    let res = bulk(
        "?pipeline_name=es_bulk_drop",
        Some("skip_error=true"),
        r#"
        {"create":{"_index":"es_bulk_pipeline"}}
        {"level":"debug","time":"2024-01-01T00:00:00Z"}
        {"create":{"_index":"es_bulk_pipeline"}}
        {"level":"info","time":"not a date"}
        {"create":{"_index":"es_bulk_pipeline"}}
        {"level":"info","time":"2024-01-01T00:00:01Z"}
    "#,
    )
    .await;
    assert_eq!(res.status(), StatusCode::OK);
    let response: Value = serde_json::from_str(&res.text().await).unwrap();
    assert_eq!(response["errors"], json!(true));
    assert_eq!(
        response["items"][0],
        json!({"create": {
            "_index": "es_bulk_pipeline",
            "_version": -1,
            "result": "noop",
            "_shards": {"total": 0, "successful": 0, "failed": 0},
            "status": 200,
        }})
    );
    assert_eq!(items(&response)[1].1, 400, "{response}");
    assert_eq!(items(&response)[2], item("create", 201, ""));
    validate_data(
        "test_elasticsearch_bulk_failures_pipeline",
        &client,
        "select level, time from es_bulk_pipeline;",
        r#"[["info",1704067201000000000]]"#,
    )
    .await;

    guard.remove_all().await;
}

pub async fn test_elasticsearch_client_compat(store_type: StorageType) {
    common_telemetry::init_default_ut_logging();
    let (app, mut guard) =
        setup_test_http_app_with_frontend(store_type, "test_elasticsearch_client_compat").await;

    let client = TestClient::new(app).await;

    // `PUT` works like `POST` for `_bulk`, and the items carry what the Java clients
    // require of a written document. The 7.x client asks for 7 compatible responses and
    // then needs `_type`.
    let res = client
        .put("/v1/elasticsearch/es_compat/_bulk")
        .header("content-type", "application/json")
        .header(
            "accept",
            "application/vnd.elasticsearch+json;compatible-with=7",
        )
        .body(
            "{\"index\":{\"_id\":\"1\"}}\n{\"@timestamp\":\"2024-01-01T00:00:00.123Z\",\"msg\":\"a\"}\n\
             {\"index\":{\"_id\":\"2\"}}\n{\"@timestamp\":1704067201000,\"msg\":\"b\"}\n\
             {\"index\":{\"_id\":\"3\"}}\n{\"@timestamp\":\"2024-01-01\",\"msg\":\"c\"}\n\
             {\"index\":{\"_id\":\"4\"}}\n{\"@timestamp\":\"yesterday\",\"msg\":\"d\"}\n",
        )
        .send()
        .await;
    assert_eq!(res.status(), StatusCode::OK);
    let response: Value = serde_json::from_str(&res.text().await).unwrap();
    assert_eq!(
        response["items"][0],
        json!({"index": {
            "_index": "es_compat",
            "_type": "_doc",
            "_id": "1",
            "_version": 1,
            "result": "created",
            "_shards": {"total": 1, "successful": 1, "failed": 0},
            "_seq_no": 0,
            "_primary_term": 1,
            "status": 201,
        }})
    );
    // A new table takes `@timestamp` as its time index; a document whose `@timestamp` is
    // not a date fails alone.
    assert_eq!(
        response["items"][3]["index"]["status"],
        json!(400),
        "{response}"
    );
    validate_data(
        "test_elasticsearch_client_compat_time_index",
        &client,
        "select \"@timestamp\", msg from es_compat order by msg;",
        r#"[[1704067200123,"a"],[1704067201000,"b"],[1704067200000,"c"]]"#,
    )
    .await;
    let res = client
        .get("/v1/sql?sql=show create table es_compat")
        .send()
        .await;
    let body = res.text().await;
    assert!(body.contains(r#"TIME INDEX (\"@timestamp\")"#), "{body}");

    // A table whose time index is already `@timestamp` reads it at the column's precision;
    // numbers are epoch milliseconds.
    for (table, precision, expected) in [
        (
            "es_compat_us",
            6,
            r#"[[1767225600123456,"iso"],[1767225600123000,"millis"]]"#,
        ),
        (
            "es_compat_ns",
            9,
            r#"[[1767225600123456789,"iso"],[1767225600123000000,"millis"]]"#,
        ),
    ] {
        let res = client
            .get(&format!(
                "/v1/sql?sql=create table {table} (\"@timestamp\" timestamp({precision}) time index, msg string)"
            ))
            .send()
            .await;
        assert_eq!(res.status(), StatusCode::OK);
        let res = client
            .post(&format!("/v1/elasticsearch/{table}/_bulk"))
            .header("content-type", "application/json")
            .body(
                "{\"index\":{}}\n{\"@timestamp\":\"2026-01-01T00:00:00.123456789Z\",\"msg\":\"iso\"}\n\
                 {\"index\":{}}\n{\"@timestamp\":1767225600123,\"msg\":\"millis\"}\n",
            )
            .send()
            .await;
        assert_eq!(res.status(), StatusCode::OK);
        let response: Value = serde_json::from_str(&res.text().await).unwrap();
        assert_eq!(response["errors"], json!(false), "{response}");
        validate_data(
            table,
            &client,
            &format!("select \"@timestamp\", msg from {table} order by msg;"),
            expected,
        )
        .await;
    }

    for path in ["/_refresh", "/es_compat/_refresh"] {
        for res in [
            client.get(&format!("/v1/elasticsearch{path}")).send().await,
            client
                .post(&format!("/v1/elasticsearch{path}"))
                .send()
                .await,
        ] {
            assert_eq!(res.status(), StatusCode::OK, "{path}");
            let body: Value = serde_json::from_str(&res.text().await).unwrap();
            assert_eq!(body["_shards"]["failed"], json!(0), "{path}");
        }
    }

    // Paths without a handler answer like Elasticsearch, with its product header.
    let res = client
        .get("/v1/elasticsearch/_nosuchpath/foo/bar")
        .send()
        .await;
    assert_eq!(res.status(), StatusCode::BAD_REQUEST);
    assert_eq!(
        res.headers().get("x-elastic-product").unwrap(),
        "Elasticsearch"
    );
    let body: Value = serde_json::from_str(&res.text().await).unwrap();
    assert_eq!(
        body,
        json!({"error": "no handler found for uri [/_nosuchpath/foo/bar] and method [GET]"})
    );

    guard.remove_all().await;
}

pub async fn test_elasticsearch_index_templates(store_type: StorageType) {
    common_telemetry::init_default_ut_logging();
    let (app, mut guard) =
        setup_test_http_app_with_frontend(store_type, "test_elasticsearch_index_templates").await;

    let client = TestClient::new(app).await;
    let put = |path: &str, body: Value| {
        client
            .put(&format!("/v1/elasticsearch{path}"))
            .header("content-type", "application/json")
            .body(body.to_string())
            .send()
    };
    let get = |path: &str| client.get(&format!("/v1/elasticsearch{path}")).send();
    let head = |path: &str| client.head(&format!("/v1/elasticsearch{path}")).send();
    let delete = |path: &str| client.delete(&format!("/v1/elasticsearch{path}")).send();
    let json_body = |res: TestResponse| async move {
        serde_json::from_str::<Value>(&res.text().await).unwrap()
    };

    // Composable index templates: the check-then-install sequence of Beats.
    assert_eq!(head("/_index_template/es_tpl").await.status(), 404);
    let first = json!({"index_patterns": ["es_tpl*"], "priority": 1});
    assert_eq!(put("/_index_template/es_tpl", first).await.status(), 200);
    let template = json!({
        "index_patterns": ["es_tpl*"],
        "priority": 10,
        "data_stream": {},
        "template": {"mappings": {
            "dynamic_templates": [
                {"strings_as_keyword": {"match_mapping_type": "string", "unmatch": "raw*", "mapping": {"type": "keyword"}}}
            ],
            "properties": {
                "message": {"type": "match_only_text"},
                "host": {"properties": {"name": {"type": "keyword"}}},
                "raw_text": {"type": "text"}
            }
        }}
    });
    let res = put("/_index_template/es_tpl", template.clone()).await;
    assert_eq!(res.status(), 200);
    assert_eq!(json_body(res).await, json!({"acknowledged": true}));
    assert_eq!(head("/_index_template/es_tpl").await.status(), 200);
    // A second PUT replaces the template.
    let expected = json!({"index_templates": [{"name": "es_tpl", "index_template": template}]});
    assert_eq!(
        json_body(get("/_index_template/es_tpl").await).await,
        expected
    );
    assert_eq!(
        json_body(get("/_index_template/es_t*").await).await,
        expected
    );
    assert_eq!(json_body(get("/_index_template").await).await, expected);
    assert_eq!(get("/_index_template/missing").await.status(), 404);
    assert_eq!(
        put("/_index_template/bad", json!({"priority": 1}))
            .await
            .status(),
        400
    );
    // Names starting with `_` are rejected, so `_simulate` is not stored as a template.
    let res = client
        .post("/v1/elasticsearch/_index_template/_simulate")
        .header("content-type", "application/json")
        .body(json!({"index_patterns": ["x*"]}).to_string())
        .send()
        .await;
    assert_eq!(res.status(), 400);
    assert_eq!(
        json_body(res).await["error"]["type"],
        json!("invalid_index_template_exception")
    );
    assert_eq!(head("/_index_template/_simulate").await.status(), 404);
    // Another template with the same priority and an overlapping pattern is rejected;
    // a different priority or a disjoint pattern is not.
    let res = put(
        "/_index_template/es_tpl_overlap",
        json!({"index_patterns": ["es_tpl_a*"], "priority": 10}),
    )
    .await;
    assert_eq!(res.status(), 400);
    assert_eq!(
        json_body(res).await["error"]["reason"],
        json!(
            "index template [es_tpl_overlap] has index patterns [es_tpl_a*] matching patterns from existing templates [es_tpl] with patterns (es_tpl => [es_tpl*]) that have the same priority [10], multiple index templates may not match during index creation, please use a different priority"
        )
    );
    assert_eq!(
        put(
            "/_index_template/es_tpl_overlap",
            json!({"index_patterns": ["es_tpl_a*"], "priority": 11}),
        )
        .await
        .status(),
        200
    );
    assert_eq!(
        delete("/_index_template/es_tpl_overlap").await.status(),
        200
    );

    // Legacy templates: the check-then-install sequence of Logstash.
    assert_eq!(head("/_template/es_legacy").await.status(), 404);
    let legacy = json!({
        "index_patterns": ["es_legacy*"],
        "order": 1,
        "mappings": {"properties": {"msg": {"type": "text"}}}
    });
    assert_eq!(
        put("/_template/es_legacy", legacy.clone()).await.status(),
        200
    );
    assert_eq!(head("/_template/es_legacy").await.status(), 200);
    assert_eq!(
        json_body(get("/_template/es_legacy").await).await,
        json!({"es_legacy": legacy})
    );
    let res = get("/_template/missing").await;
    assert_eq!(res.status(), 404);
    assert_eq!(json_body(res).await, json!({}));

    // Data streams need a matching template with `data_stream`.
    assert_eq!(get("/_data_stream/es_tpl_ds").await.status(), 404);
    assert_eq!(
        put("/_data_stream/es_tpl_ds", json!({})).await.status(),
        200
    );
    let res = get("/_data_stream/es_tpl_ds").await;
    assert_eq!(res.status(), 200);
    let stream = &json_body(res).await["data_streams"][0];
    assert_eq!(stream["name"], json!("es_tpl_ds"));
    assert_eq!(stream["template"], json!("es_tpl"));
    assert_eq!(
        put("/_data_stream/es_tpl_ds", json!({})).await.status(),
        400
    );
    assert_eq!(put("/_data_stream/other_ds", json!({})).await.status(), 400);

    // Index creation stores the mappings for the table the first write creates.
    let index = json!({"mappings": {"properties": {"note": {"type": "text"}}}});
    let res = put("/es_idx", index.clone()).await;
    assert_eq!(res.status(), 200);
    assert_eq!(
        json_body(res).await,
        json!({"acknowledged": true, "shards_acknowledged": true, "index": "es_idx"})
    );
    assert_eq!(head("/es_idx").await.status(), 200);
    assert_eq!(
        json_body(get("/es_idx").await).await,
        json!({"es_idx": {"aliases": {}, "mappings": index["mappings"], "settings": {}}})
    );
    assert_eq!(put("/es_idx", json!({})).await.status(), 400);
    assert_eq!(head("/es_missing").await.status(), 404);
    assert_eq!(get("/es_missing").await.status(), 404);

    let res = send_req(
        &client,
        vec![(
            HeaderName::from_static("content-type"),
            HeaderValue::from_static("application/json"),
        )],
        "/v1/elasticsearch/_bulk",
        r#"
        {"create":{"_index":"es_tpl_ds"}}
        {"message":"hello world","host":{"name":"h1"},"tag":"t","raw_text":"r","raw_line":"l","count":1}
        {"create":{"_index":"es_legacy_1"}}
        {"msg":"m","other":"o"}
        {"create":{"_index":"es_idx"}}
        {"note":"n","plain":"p"}
        "#
        .as_bytes()
        .to_vec(),
        false,
    )
    .await;
    assert_eq!(res.status(), StatusCode::OK);
    assert_eq!(json_body(res).await["errors"], json!(false));

    async fn column_index(client: &TestClient, table: &str, column: &str) -> &'static str {
        let res = client
            .get(&format!("/v1/sql?sql=show create table {table}"))
            .send()
            .await;
        assert_eq!(res.status(), StatusCode::OK);
        let body: Value = serde_json::from_str(&res.text().await).unwrap();
        let sql = body["output"][0]["records"]["rows"][0][1].as_str().unwrap();
        let line = sql
            .lines()
            .find(|l| l.trim_start().starts_with(&format!("\"{column}\"")))
            .unwrap_or_else(|| panic!("no column {column} in {sql}"));
        match (
            line.contains("FULLTEXT INDEX"),
            line.contains("SKIPPING INDEX"),
        ) {
            (true, false) => "fulltext",
            (false, true) => "skipping",
            (false, false) => "none",
            _ => panic!("both indexes on {line}"),
        }
    }
    for (table, column, expected) in [
        ("es_tpl_ds", "message", "fulltext"),
        ("es_tpl_ds", "host.name", "skipping"),
        // Explicit properties win over dynamic templates.
        ("es_tpl_ds", "raw_text", "fulltext"),
        // Strings left to the dynamic template.
        ("es_tpl_ds", "tag", "skipping"),
        ("es_tpl_ds", "raw_line", "none"),
        ("es_legacy_1", "msg", "fulltext"),
        ("es_legacy_1", "other", "none"),
        ("es_idx", "note", "fulltext"),
        ("es_idx", "plain", "none"),
    ] {
        assert_eq!(
            column_index(&client, table, column).await,
            expected,
            "{table}.{column}"
        );
    }
    assert_eq!(get("/_data_stream/es_tpl_ds").await.status(), 200);
    // A write that creates the table of a data stream template makes it a data stream;
    // a plain table is not one.
    let res = send_req(
        &client,
        vec![(
            HeaderName::from_static("content-type"),
            HeaderValue::from_static("application/json"),
        )],
        "/v1/elasticsearch/_bulk",
        r#"
        {"create":{"_index":"es_tpl_auto"}}
        {"message":"auto"}
        "#
        .as_bytes()
        .to_vec(),
        false,
    )
    .await;
    assert_eq!(json_body(res).await["errors"], json!(false));
    assert_eq!(get("/_data_stream/es_tpl_auto").await.status(), 200);
    assert_eq!(get("/_data_stream/es_idx").await.status(), 404);

    // Dropping the table of an index drops the index: it no longer exists and can be
    // created again.
    assert_eq!(head("/es_idx").await.status(), 200);
    let res = client.get("/v1/sql?sql=drop table es_idx").send().await;
    assert_eq!(res.status(), StatusCode::OK);
    assert_eq!(head("/es_idx").await.status(), 404);
    assert_eq!(get("/es_idx").await.status(), 404);
    let recreated = json!({"mappings": {"properties": {"plain": {"type": "keyword"}}}});
    assert_eq!(put("/es_idx", recreated.clone()).await.status(), 200);
    assert_eq!(head("/es_idx").await.status(), 200);
    assert_eq!(
        json_body(get("/es_idx").await).await["es_idx"]["mappings"],
        recreated["mappings"]
    );

    // Templates belong to the database they were put in.
    let res = client
        .get("/v1/sql?sql=create database es_other")
        .send()
        .await;
    assert_eq!(res.status(), StatusCode::OK);
    assert_eq!(
        get("/_index_template/es_tpl?db=es_other").await.status(),
        404
    );
    let res = send_req(
        &client,
        vec![(
            HeaderName::from_static("content-type"),
            HeaderValue::from_static("application/json"),
        )],
        "/v1/elasticsearch/_bulk?db=es_other",
        r#"
        {"create":{"_index":"es_tpl_other"}}
        {"message":"hello"}
        "#
        .as_bytes()
        .to_vec(),
        false,
    )
    .await;
    assert_eq!(json_body(res).await["errors"], json!(false));
    assert_eq!(
        column_index(&client, "es_other.es_tpl_other", "message").await,
        "none"
    );

    // One row per template: the replaced version is gone.
    validate_data(
        "test_elasticsearch_index_templates",
        &client,
        "select kind, db, name from greptime_private.elasticsearch_metadata order by kind, name;",
        r#"[["data_stream","public","es_tpl_auto"],["data_stream","public","es_tpl_ds"],["index","public","es_idx"],["index_template","public","es_tpl"],["template","public","es_legacy"]]"#,
    )
    .await;

    // A table created again by a write, without a new `PUT /<index>`, does not take the
    // mappings of the dropped one.
    let bulk = |body: &'static str| {
        client
            .post("/v1/elasticsearch/_bulk")
            .header("content-type", "application/json")
            .body(body)
            .send()
    };
    let gen_index = json!({"mappings": {"properties": {"future": {"type": "keyword"}}}});
    assert_eq!(put("/es_gen", gen_index.clone()).await.status(), 200);
    let res = bulk("{\"create\":{\"_index\":\"es_gen\"}}\n{\"msg\":\"a\"}\n").await;
    assert_eq!(json_body(res).await["errors"], json!(false));
    assert_eq!(
        json_body(get("/es_gen").await).await["es_gen"]["mappings"],
        gen_index["mappings"]
    );
    let res = client.get("/v1/sql?sql=drop table es_gen").send().await;
    assert_eq!(res.status(), StatusCode::OK);
    let res = bulk("{\"create\":{\"_index\":\"es_gen\"}}\n{\"msg\":\"b\"}\n").await;
    assert_eq!(json_body(res).await["errors"], json!(false));
    let res = bulk("{\"create\":{\"_index\":\"es_gen\"}}\n{\"future\":\"f\"}\n").await;
    assert_eq!(json_body(res).await["errors"], json!(false));
    assert_eq!(column_index(&client, "es_gen", "future").await, "none");
    assert_eq!(
        json_body(get("/es_gen").await).await["es_gen"]["mappings"],
        json!({})
    );

    // A data stream created by `PUT /_data_stream` is bound to the table its first write
    // creates, even after its template is gone; dropping the table drops the stream.
    let bulk_one = |index: &'static str| {
        client
            .post("/v1/elasticsearch/_bulk")
            .header("content-type", "application/json")
            .body(format!(
                "{{\"create\":{{\"_index\":\"{index}\"}}}}\n{{\"msg\":\"m\"}}\n"
            ))
            .send()
    };
    let ds_template =
        |pattern: &str| json!({"index_patterns": [pattern], "priority": 50, "data_stream": {}});
    assert_eq!(
        put("/_index_template/es_ds2", ds_template("es_ds2*"))
            .await
            .status(),
        200
    );
    assert_eq!(put("/_data_stream/es_ds2-a", json!({})).await.status(), 200);
    assert_eq!(delete("/_index_template/es_ds2").await.status(), 200);
    assert_eq!(
        json_body(bulk_one("es_ds2-a").await).await["errors"],
        json!(false)
    );
    assert_eq!(get("/_data_stream/es_ds2-a").await.status(), 200);
    let res = client
        .get("/v1/sql?sql=drop table \"es_ds2-a\"")
        .send()
        .await;
    assert_eq!(res.status(), StatusCode::OK);
    assert_eq!(get("/_data_stream/es_ds2-a").await.status(), 404);
    assert_eq!(head("/es_ds2-a").await.status(), 404);
    assert_eq!(put("/es_ds2-a", json!({})).await.status(), 200);

    // An index created by `PUT /<index>` stays a plain index when a data stream template
    // matching it is added before the first write.
    let plain = json!({"mappings": {"properties": {"msg": {"type": "text"}}}});
    assert_eq!(put("/es_ds3-a", plain.clone()).await.status(), 200);
    assert_eq!(
        put("/_index_template/es_ds3", ds_template("es_ds3*"))
            .await
            .status(),
        200
    );
    assert_eq!(
        json_body(bulk_one("es_ds3-a").await).await["errors"],
        json!(false)
    );
    assert_eq!(get("/_data_stream/es_ds3-a").await.status(), 404);
    assert_eq!(
        json_body(get("/es_ds3-a").await).await["es_ds3-a"]["mappings"],
        plain["mappings"]
    );
    assert_eq!(
        column_index(&client, "\"es_ds3-a\"", "msg").await,
        "fulltext"
    );

    // The key that binds a stored index to its table is reserved.
    assert_eq!(
        put("/es_reserved", json!({"greptime_table_id": 1}))
            .await
            .status(),
        400
    );
    assert_eq!(head("/es_reserved").await.status(), 404);

    // Plain indices and data streams share names.
    let res = client
        .get("/v1/sql?sql=create table es_tpl_plain (ts timestamp time index)")
        .send()
        .await;
    assert_eq!(res.status(), StatusCode::OK);
    assert_eq!(
        put("/_data_stream/es_tpl_plain", json!({})).await.status(),
        400
    );
    assert_eq!(
        put("/_data_stream/es_tpl_pending", json!({}))
            .await
            .status(),
        200
    );
    let res = put("/es_tpl_pending", json!({})).await;
    assert_eq!(res.status(), 400);
    assert_eq!(
        json_body(res).await["error"]["type"],
        json!("resource_already_exists_exception")
    );

    let res = delete("/_index_template/es_tpl").await;
    assert_eq!(res.status(), 200);
    assert_eq!(head("/_index_template/es_tpl").await.status(), 404);
    assert_eq!(delete("/_index_template/es_tpl").await.status(), 404);
    assert_eq!(delete("/_template/es_legacy").await.status(), 200);
    assert_eq!(get("/_template").await.status(), 200);
    assert_eq!(json_body(get("/_template").await).await, json!({}));

    guard.remove_all().await;
}

pub async fn test_log_query(store_type: StorageType) {
    common_telemetry::init_default_ut_logging();
    let (app, mut guard) = setup_test_http_app_with_frontend(store_type, "test_log_query").await;

    let client = TestClient::new(app).await;

    // prepare data with SQL API
    let res = client
        .get("/v1/sql?sql=create table logs (`ts` timestamp time index, `message` string fulltext index with(backend='bloom'));")
        .send()
        .await;
    assert_eq!(res.status(), StatusCode::OK, "{:?}", res.text().await);
    let res = client
        .post(
            "/v1/sql?sql=insert into logs values ('2024-11-06 23:59:59', 'before-date-end'), ('2024-11-07 10:53:50', 'before-explicit-end'), ('2024-11-07 10:53:51', 'at-explicit-end'), ('2024-11-07 10:53:52', 'after-explicit-end');",
        )
        .header("Content-Type", "application/x-www-form-urlencoded")
        .send()
        .await;
    assert_eq!(res.status(), StatusCode::OK, "{:?}", res.text().await);

    // test log query
    let mut log_query = LogQuery {
        table: TableName {
            catalog_name: "greptime".to_string(),
            schema_name: "public".to_string(),
            table_name: "logs".to_string(),
        },
        time_filter: TimeFilter {
            start: Some("2024-11-07".to_string()),
            end: Some("2024-11-07T10:53:51Z".to_string()),
            span: None,
        },
        limit: Limit {
            skip: None,
            fetch: Some(3),
        },
        columns: vec!["ts".to_string(), "message".to_string()],
        filters: Default::default(),
        context: Context::None,
        exprs: vec![],
    };
    let res = client
        .post("/v1/logs")
        .header("Content-Type", "application/json")
        .body(serde_json::to_string(&log_query).unwrap())
        .send()
        .await;

    assert_eq!(res.status(), StatusCode::OK, "{:?}", res.text().await);
    let resp = res.text().await;
    let v = get_rows_from_output(&resp);
    assert_eq!(v, "[[1730976830000,\"before-explicit-end\"]]");

    log_query.time_filter.start = Some("2024-11-06".to_string());
    log_query.time_filter.end = Some("2024-11-07".to_string());
    log_query.limit.fetch = Some(4);
    let res = client
        .post("/v1/logs")
        .header("Content-Type", "application/json")
        .body(serde_json::to_string(&log_query).unwrap())
        .send()
        .await;

    assert_eq!(res.status(), StatusCode::OK, "{:?}", res.text().await);
    let resp = res.text().await;
    let output = serde_json::from_str::<Value>(&resp).unwrap();
    let rows = output["output"][0]["records"]["rows"].as_array().unwrap();
    let mut messages = rows
        .iter()
        .map(|row| row[1].as_str().unwrap())
        .collect::<Vec<_>>();
    messages.sort_unstable();
    assert_eq!(
        messages,
        vec![
            "after-explicit-end",
            "at-explicit-end",
            "before-date-end",
            "before-explicit-end",
        ]
    );

    // The fulltext index file is only written on flush. Replay the log query to
    // cover the SST read path, and add a `matches_term` query, which is the
    // predicate the index applier actually recognises.
    flush_table(&client, "logs").await;
    let res = client
        .post("/v1/logs")
        .header("Content-Type", "application/json")
        .body(serde_json::to_string(&log_query).unwrap())
        .send()
        .await;
    assert_eq!(res.status(), StatusCode::OK, "{:?}", res.text().await);
    let resp = res.text().await;
    let output = serde_json::from_str::<Value>(&resp).unwrap();
    let rows = output["output"][0]["records"]["rows"].as_array().unwrap();
    let mut flushed_messages = rows
        .iter()
        .map(|row| row[1].as_str().unwrap())
        .collect::<Vec<_>>();
    flushed_messages.sort_unstable();
    assert_eq!(flushed_messages, messages);

    validate_data(
        "log_query_fulltext_index",
        &client,
        "select message from logs where matches_term(message, 'at-explicit-end')",
        r#"[["at-explicit-end"]]"#,
    )
    .await;

    let res = client
        .get("/v1/sql?sql=create table logs_limit (`ts` timestamp time index, `message` string);")
        .send()
        .await;
    assert_eq!(res.status(), StatusCode::OK, "{:?}", res.text().await);
    let res = client
        .get("/v1/sql?sql=insert into logs_limit select number, 'hello' from numbers limit 1001;")
        .send()
        .await;
    assert_eq!(res.status(), StatusCode::OK, "{:?}", res.text().await);

    let aggregate_query = LogQuery {
        table: TableName::new("greptime", "public", "logs_limit"),
        time_filter: TimeFilter {
            start: Some("1970-01-01T00:00:00Z".to_string()),
            end: Some("1970-01-01T00:00:02Z".to_string()),
            span: None,
        },
        limit: Limit {
            skip: None,
            fetch: None,
        },
        columns: vec![],
        filters: Default::default(),
        context: Context::None,
        exprs: vec![LogExpr::AggrFunc {
            expr: vec![AggFunc::new(
                "count".to_string(),
                vec![LogExpr::NamedIdent("message".to_string())],
                Some("count_result".to_string()),
            )],
            by: vec![],
        }],
    };
    let res = client
        .post("/v1/logs")
        .header("Content-Type", "application/json")
        .body(serde_json::to_string(&aggregate_query).unwrap())
        .send()
        .await;
    assert_eq!(res.status(), StatusCode::OK, "{:?}", res.text().await);
    assert_eq!(get_rows_from_output(&res.text().await), "[[1001]]");

    let mut output_query = LogQuery {
        table: TableName::new("greptime", "public", "logs_limit"),
        time_filter: TimeFilter {
            start: Some("1970-01-01T00:00:00Z".to_string()),
            end: Some("1970-01-01T00:00:02Z".to_string()),
            span: None,
        },
        limit: Limit {
            skip: None,
            fetch: None,
        },
        columns: vec!["ts".to_string(), "message".to_string()],
        filters: Default::default(),
        context: Context::None,
        exprs: vec![],
    };
    let res = client
        .post("/v1/logs")
        .header("Content-Type", "application/json")
        .body(serde_json::to_string(&output_query).unwrap())
        .send()
        .await;
    assert_eq!(res.status(), StatusCode::OK, "{:?}", res.text().await);
    assert_eq!(get_output_row_count(&res.text().await), 1000);

    output_query.limit.fetch = Some(17);
    let res = client
        .post("/v1/logs")
        .header("Content-Type", "application/json")
        .body(serde_json::to_string(&output_query).unwrap())
        .send()
        .await;
    assert_eq!(res.status(), StatusCode::OK, "{:?}", res.text().await);
    assert_eq!(get_output_row_count(&res.text().await), 17);

    guard.remove_all().await;
}

pub async fn test_jaeger_v3_query_api(
    store_type: StorageType,
) -> Result<(), Box<dyn std::error::Error>> {
    let (app, mut guard) =
        setup_test_http_app_with_frontend(store_type, "test_jaeger_v3_query_api").await;
    let client = TestClient::new(app).await;
    for (path, expected_status, expected) in [
        ("services", StatusCode::OK, json!({"services":[]})),
        (
            "trace-summaries?query.startTimeMin=2026-01-01T00:00:00Z&query.startTimeMax=2026-01-02T00:00:00Z",
            StatusCode::OK,
            json!({"summaries":[]}),
        ),
        (
            "operations?service=checkout",
            StatusCode::OK,
            json!({"operations":[]}),
        ),
        (
            "traces/00000000000000000000000000000001",
            StatusCode::NOT_FOUND,
            json!({"error":{"httpCode":404,"message":"No traces found"}}),
        ),
    ] {
        let response = client
            .get(&format!("/v1/jaeger/api/v3/{path}"))
            .send()
            .await;
        assert_eq!(response.status(), expected_status, "{path}");
        assert_eq!(
            serde_json::from_str::<Value>(&response.text().await)?,
            expected
        );
    }
    for path in [
        "operations",
        "traces",
        "traces/not-hex",
        "traces/0000000000000001?startTime=invalid",
        "traces/0000000000000001?rawTraces=invalid",
        "traces?query.startTimeMin=2026-01-01T00:00:00Z&query.startTimeMax=2026-01-02T00:00:00Z&query.searchDepth=10001",
        "trace-summaries?query.startTimeMin=2026-01-01T00:00:00Z&query.startTimeMax=2026-01-02T00:00:00Z&query.searchDepth=10001",
    ] {
        let response = client
            .get(&format!("/v1/jaeger/api/v3/{path}"))
            .send()
            .await;
        assert_eq!(response.status(), StatusCode::BAD_REQUEST, "{path}");
        let body: Value = serde_json::from_str(&response.text().await)?;
        assert_eq!(body["error"]["httpCode"], 400);
    }

    // The parent starts before the search window. A matching child must return the whole trace.
    let start = chrono::Utc::now()
        .timestamp_nanos_opt()
        .ok_or("Timestamp out of range")? as u64;
    let start = start / 1_000_000_000 * 1_000_000_000 + 123;
    let timestamp = |ns: u64| {
        chrono::DateTime::from_timestamp_nanos(ns as i64)
            .to_rfc3339_opts(chrono::SecondsFormat::Nanos, true)
    };
    let request: ExportTraceServiceRequest = serde_json::from_value(json!({"resourceSpans":[
        {"resource":{"attributes":[make_string_attr("service.name","checkout"), make_string_attr("service.instance.id","one")]},
         "scopeSpans":[{"scope":{"name":"sdk","version":"1.0","attributes":[make_string_attr("scope.key","value"), {"key":"scope.bytes","value":{"bytesValue":"AQID/w=="}}]},"spans":[{
            "traceId":"000000000000000000000000000000ab", "spanId":"0000000000000001", "name":"parent", "kind":2,
            "startTimeUnixNano":start.to_string(), "endTimeUnixNano":(start+2000).to_string()
         }]}]},
        {"resource":{"attributes":[make_string_attr("service.name","checkout"), make_string_attr("service.instance.id","two"), {"key":"resource.bytes","value":{"bytesValue":"AQID/w=="}}]},
         "scopeSpans":[{"scope":{"name":"sdk","version":"1.0","attributes":[make_string_attr("scope.key","value"), {"key":"scope.bytes","value":{"bytesValue":"AQID/w=="}}]},"spans":[{
            "traceId":"000000000000000000000000000000ab", "spanId":"0000000000000002", "parentSpanId":"0000000000000001", "name":"child", "kind":3,
            "traceState":"vendor=value", "startTimeUnixNano":(start+1000).to_string(), "endTimeUnixNano":(start+1999).to_string(),
            "attributes":[make_int_attr("http.status_code",500),make_bool_attr("failed",true),
                {"key":"bytes","value":{"bytesValue":"AQID/w=="}},
                {"key":"integers","value":{"arrayValue":{"values":[{"intValue":"1"},{"intValue":"2"},{"intValue":"3"},{"intValue":"255"}]}}},
                {"key":"nested","value":{"arrayValue":{"values":[{"intValue":"9223372036854775807"},{"kvlistValue":{"values":[make_string_attr("key","value")]}}]}}}],
            "events":[{"name":"exception","timeUnixNano":(start+1011).to_string(),"attributes":[make_string_attr("message","failure")]}],
            "links":[{"traceId":"000000000000000000000000000000cd","spanId":"0000000000000003","traceState":"link=value","attributes":[make_bool_attr("remote",true)]}],
            "status":{"code":2,"message":"failure"}
         }, {
            "traceId":"000000000000000000000000000000cd", "spanId":"0000000000000003", "name":"boundary", "kind":2,
            "startTimeUnixNano":(start+2000).to_string(), "endTimeUnixNano":(start+3000).to_string()
         }]}]}
    ]}))?;
    for pipeline in [
        "greptime_trace_v0",
        GREPTIME_INTERNAL_TRACE_PIPELINE_V1_NAME,
        GREPTIME_INTERNAL_TRACE_PIPELINE_V2_NAME,
    ] {
        let table = format!("jaeger_api_v3_{pipeline}");
        let response = send_req(
            &client,
            vec![
                (
                    HeaderName::from_static("content-type"),
                    HeaderValue::from_static("application/x-protobuf"),
                ),
                (
                    HeaderName::from_static("x-greptime-pipeline-name"),
                    HeaderValue::from_str(pipeline)?,
                ),
                (
                    HeaderName::from_static("x-greptime-trace-table-name"),
                    HeaderValue::from_str(&table)?,
                ),
            ],
            "/v1/otlp/v1/traces",
            request.encode_to_vec(),
            false,
        )
        .await;
        assert_eq!(response.status(), StatusCode::OK);
        for (path, expected) in [
            ("services", json!({"services":["checkout"]})),
            (
                "operations?service=checkout&span_kind=client",
                json!({"operations":[{"name":"child","spanKind":"client"}]}),
            ),
            (
                "operations?service=checkout&spanKind=client",
                json!({"operations":[{"name":"child","spanKind":"client"}]}),
            ),
        ] {
            let response = client
                .get(&format!("/v1/jaeger/api/v3/{path}"))
                .header("x-greptime-trace-table-name", &table)
                .send()
                .await;
            assert_eq!(response.status(), StatusCode::OK);
            assert_eq!(
                serde_json::from_str::<Value>(&response.text().await)?,
                expected
            );
        }
        for flushed in [false, true] {
            if flushed {
                let response = client
                    .post("/v1/sql")
                    .form(&[("sql", format!("ADMIN FLUSH_TABLE('{table}')"))])
                    .send()
                    .await;
                assert_eq!(response.status(), StatusCode::OK);
            }
            let response = client.get(&format!(
                "/v1/jaeger/api/v3/trace-summaries?query.serviceName=checkout&query.startTimeMin={}&query.startTimeMax={}",
                timestamp(start+1000), timestamp(start+2000),
            )).header("x-greptime-trace-table-name", &table).send().await;
            assert_eq!(response.status(), StatusCode::OK);
            let body: Value = serde_json::from_str(&response.text().await)?;
            assert_eq!(
                body,
                json!({"summaries":[{
                    "traceId":"000000000000000000000000000000ab",
                    "rootServiceName":"checkout", "rootOperationName":"parent",
                    "minStartTimeUnixNano":start.to_string(), "maxEndTimeUnixNano":(start+2000).to_string(),
                    "spanCount":2, "errorSpanCount":1, "orphanSpanCount":0,
                    "services":[{"name":"checkout", "spanCount":2, "errorSpanCount":1}],
                }]})
            );
            for path in [
                "traces/00000000000000AB".to_string(),
                format!(
                    "traces/00000000000000AB?startTime={}",
                    timestamp(start + 1000)
                ),
                format!("traces/00000000000000AB?endTime={}", timestamp(start + 500)),
                format!(
                    "traces/00000000000000AB?start_time={}&end_time={}",
                    timestamp(start + 500),
                    timestamp(start + 999)
                ),
                format!(
                    "traces?query.startTimeMin={}&query.startTimeMax={}&query.searchDepth=0",
                    timestamp(start + 1000),
                    timestamp(start + 2000)
                ),
                format!(
                    "traces?query.service_name=checkout&query.operation_name=child&query.start_time_min={}&query.start_time_max={}&query.num_traces=1&query.duration_min=999ns&query.duration_max=999ns&query.attributes={}",
                    timestamp(start + 1000),
                    timestamp(start + 2000),
                    encode(r#"{"http.status_code":"500","failed":"true"}"#)
                ),
                format!(
                    "traces?query.startTimeMin={}&query.startTimeMax={}&query.attributes={}",
                    timestamp(start + 1000),
                    timestamp(start + 2000),
                    encode(r#"{"service.instance.id":"two"}"#)
                ),
            ] {
                let response = client
                    .get(&format!("/v1/jaeger/api/v3/{path}"))
                    .header("x-greptime-trace-table-name", &table)
                    .send()
                    .await;
                let status = response.status();
                let body: Value = serde_json::from_str(&response.text().await)?;
                assert_eq!(status, StatusCode::OK, "{pipeline}: {path}: {body}");
                let resources = body["result"]["resourceSpans"]
                    .as_array()
                    .ok_or("Missing resource spans")?;
                let spans: Vec<_> = resources
                    .iter()
                    .flat_map(|r| r["scopeSpans"][0]["spans"].as_array().unwrap())
                    .collect();
                assert_eq!(spans.len(), 2, "{body}");
                assert!(
                    spans
                        .iter()
                        .all(|span| span["traceId"] == "000000000000000000000000000000ab")
                );
                let child = spans
                    .iter()
                    .find(|span| span["name"] == "child")
                    .ok_or("Missing child span")?;
                assert_eq!(child["startTimeUnixNano"], (start + 1000).to_string());
                assert_eq!(child["endTimeUnixNano"], (start + 1999).to_string());
                assert_eq!(child["parentSpanId"], "0000000000000001");
                assert_eq!(child["kind"], 3);
                assert_eq!(child["status"]["code"], 2);
                assert_eq!(child["traceState"], "vendor=value");
                assert_eq!(
                    child["events"][0]["timeUnixNano"],
                    (start + 1011).to_string()
                );
                assert_eq!(child["links"][0]["traceState"], "link=value");
                assert_eq!(
                    child["links"][0]["attributes"][0]["value"]["boolValue"],
                    true
                );
                let nested = child["attributes"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .find(|attr| attr["key"] == "nested")
                    .unwrap();
                assert_eq!(
                    nested["value"]["arrayValue"]["values"][0]["intValue"],
                    "9223372036854775807"
                );
                let attribute = |values: &Value, key: &str| {
                    values
                        .as_array()
                        .unwrap()
                        .iter()
                        .find(|attr| attr["key"] == key)
                        .unwrap()["value"]
                        .clone()
                };
                assert_eq!(
                    attribute(&child["attributes"], "integers"),
                    json!({"arrayValue":{"values":[{"intValue":"1"},{"intValue":"2"},{"intValue":"3"},{"intValue":"255"}]}})
                );
                if pipeline == GREPTIME_INTERNAL_TRACE_PIPELINE_V1_NAME {
                    assert_eq!(
                        attribute(&child["attributes"], "bytes"),
                        json!({"bytesValue":"AQID/w=="})
                    );
                }
                for resource in resources {
                    let span = &resource["scopeSpans"][0]["spans"][0];
                    let attrs = resource["resource"]["attributes"].as_array().unwrap();
                    let instance = attrs
                        .iter()
                        .find(|attr| attr["key"] == "service.instance.id")
                        .unwrap();
                    assert_eq!(
                        instance["value"]["stringValue"],
                        if span["name"] == "parent" {
                            "one"
                        } else {
                            "two"
                        }
                    );
                    let scope_attrs = &resource["scopeSpans"][0]["scope"]["attributes"];
                    assert_eq!(
                        attribute(scope_attrs, "scope.key"),
                        json!({"stringValue":"value"})
                    );
                    if pipeline == GREPTIME_INTERNAL_TRACE_PIPELINE_V1_NAME {
                        assert_eq!(
                            attribute(scope_attrs, "scope.bytes"),
                            json!({"bytesValue":"AQID/w=="})
                        );
                        if span["name"] == "child" {
                            assert_eq!(
                                attribute(&resource["resource"]["attributes"], "resource.bytes"),
                                json!({"bytesValue":"AQID/w=="})
                            );
                        }
                    }
                }
            }
            // Instance `one` is on the parent, which starts before the search window.
            let response = client
                .get(&format!(
                    "/v1/jaeger/api/v3/traces?query.startTimeMin={}&query.startTimeMax={}&query.attributes={}",
                    timestamp(start + 1000),
                    timestamp(start + 2000),
                    encode(r#"{"service.instance.id":"one"}"#)
                ))
                .header("x-greptime-trace-table-name", &table)
                .send()
                .await;
            assert_eq!(response.status(), StatusCode::NOT_FOUND, "{pipeline}");
        }
        // Legacy clients continue receiving Jaeger JSON at the old URL.
        let response = client
            .get("/v1/jaeger/api/traces/000000000000000000000000000000ab")
            .header("x-greptime-trace-table-name", &table)
            .send()
            .await;
        assert_eq!(response.status(), StatusCode::OK);
        let body: Value = serde_json::from_str(&response.text().await)?;
        assert_eq!(body["data"][0]["spans"].as_array().unwrap().len(), 2);
    }
    guard.remove_all().await;
    Ok(())
}

pub async fn test_jaeger_query_api(store_type: StorageType) {
    common_telemetry::init_default_ut_logging();
    let (app, mut guard) =
        setup_test_http_app_with_frontend(store_type, "test_jaeger_query_api").await;

    let client = TestClient::new(app).await;

    // Test empty response for `/api/services` API before writing any traces.
    let res = client.get("/v1/jaeger/api/services").send().await;
    assert_eq!(StatusCode::OK, res.status());
    let expected = r#"
    {
        "data": null,
        "total": 0,
        "limit": 0,
        "offset": 0,
        "errors": []
    }
    "#;
    let resp: Value = serde_json::from_str(&res.text().await).unwrap();
    let expected: Value = serde_json::from_str(expected).unwrap();
    assert_eq!(resp, expected);

    let content = r#"
    {
        "resourceSpans": [
            {
                "resource": {
                    "attributes": [
                        {
                            "key": "service.name",
                            "value": {
                                "stringValue": "test-jaeger-query-api"
                            }
                        }
                    ]
                },
                "scopeSpans": [
                    {
                        "scope": {
                        "name": "test-jaeger-query-api",
                        "version": "1.0.0"
                        },
                        "spans": [
                            {
                                "traceId": "5611dce1bc9ebed65352d99a027b08ea",
                                "spanId": "008421dbbd33a3e9",
                                "name": "access-mysql",
                                "kind": 2,
                                "startTimeUnixNano": "1738726754492421000",
                                "endTimeUnixNano": "1738726754592421000",
                                "attributes": [
                                    {
                                        "key": "operation.type",
                                        "value": {
                                        "stringValue": "access-mysql"
                                        }
                                    },
                                    {
                                        "key": "net.peer.ip",
                                        "value": {
                                        "stringValue": "1.2.3.4"
                                        }
                                    },
                                    {
                                        "key": "peer.service",
                                        "value": {
                                        "stringValue": "test-jaeger-query-api"
                                        }
                                    }
                                ],
                                "status": {
                                    "message": "success",
                                    "code": 0
                                }
                            }
                        ]
                    },
                    {
                        "scope": {
                        "name": "test-jaeger-query-api",
                        "version": "1.0.0"
                        },
                        "spans": [
                            {
                                "traceId": "5611dce1bc9ebed65352d99a027b08ea",
                                "spanId": "ffa03416a7b9ea48",
                                "name": "access-redis",
                                "kind": 2,
                                "startTimeUnixNano": "1738726754492422000",
                                "endTimeUnixNano": "1738726754592422000",
                                "attributes": [
                                    {
                                        "key": "operation.type",
                                        "value": {
                                        "stringValue": "access-redis"
                                        }
                                    },
                                    {
                                        "key": "net.peer.ip",
                                        "value": {
                                        "stringValue": "1.2.3.4"
                                        }
                                    },
                                    {
                                        "key": "peer.service",
                                        "value": {
                                        "stringValue": "test-jaeger-query-api"
                                        }
                                    }
                                ],
                                "status": {
                                    "message": "success",
                                    "code": 0
                                }
                            }
                        ]
                    }
                ],
                "schemaUrl": "https://opentelemetry.io/schemas/1.4.0"
            }
        ]
    }
    "#;

    let req: ExportTraceServiceRequest = serde_json::from_str(content).unwrap();
    let body = req.encode_to_vec();

    // write traces data.
    let res = send_req(
        &client,
        vec![
            (
                HeaderName::from_static("content-type"),
                HeaderValue::from_static("application/x-protobuf"),
            ),
            (
                HeaderName::from_static("x-greptime-pipeline-name"),
                HeaderValue::from_static("greptime_trace_v0"),
            ),
        ],
        "/v1/otlp/v1/traces",
        body.clone(),
        false,
    )
    .await;
    assert_eq!(StatusCode::OK, res.status());

    // Test `/api/services` API.
    let res = client.get("/v1/jaeger/api/services").send().await;
    assert_eq!(StatusCode::OK, res.status());
    let expected = r#"
    {
        "data": [
            "test-jaeger-query-api"
        ],
        "total": 1,
        "limit": 0,
        "offset": 0,
        "errors": []
    }
    "#;
    let resp: Value = serde_json::from_str(&res.text().await).unwrap();
    let expected: Value = serde_json::from_str(expected).unwrap();
    assert_eq!(resp, expected);

    // Test `/api/operations` API.
    let res = client
        .get("/v1/jaeger/api/operations?service=test-jaeger-query-api&start=1738726754492421&end=1738726754642422")
        .send()
        .await;
    assert_eq!(StatusCode::OK, res.status());
    let expected = r#"
    {
        "data": [
            {
                "name": "access-mysql",
                "spanKind": "server"
            },
            {
                "name": "access-redis",
                "spanKind": "server"
            }
        ],
        "total": 2,
        "limit": 0,
        "offset": 0,
        "errors": []
    }
    "#;
    let resp: Value = serde_json::from_str(&res.text().await).unwrap();
    let expected: Value = serde_json::from_str(expected).unwrap();
    assert_eq!(resp, expected);

    // Test `/api/services/{service_name}/operations` API.
    let res = client
        .get("/v1/jaeger/api/services/test-jaeger-query-api/operations?start=1738726754492421&end=1738726754642422")
        .send()
        .await;
    assert_eq!(StatusCode::OK, res.status());
    let expected = r#"
    {
        "data": [
            "access-mysql",
            "access-redis"
        ],
        "total": 2,
        "limit": 0,
        "offset": 0,
        "errors": []
    }
    "#;
    let resp: Value = serde_json::from_str(&res.text().await).unwrap();
    let expected: Value = serde_json::from_str(expected).unwrap();
    assert_eq!(resp, expected);

    // Test `/api/traces/{trace_id}` API.
    let res = client
        .get("/v1/jaeger/api/traces/5611dce1bc9ebed65352d99a027b08ea")
        .send()
        .await;
    assert_eq!(StatusCode::OK, res.status());
    let expected = r#"
{
  "data": [
    {
      "traceID": "5611dce1bc9ebed65352d99a027b08ea",
      "spans": [
        {
          "traceID": "5611dce1bc9ebed65352d99a027b08ea",
          "spanID": "ffa03416a7b9ea48",
          "operationName": "access-redis",
          "references": [],
          "startTime": 1738726754492422,
          "duration": 100000,
          "tags": [
            {
              "key": "net.peer.ip",
              "type": "string",
              "value": "1.2.3.4"
            },
            {
              "key": "operation.type",
              "type": "string",
              "value": "access-redis"
            },
            {
              "key": "otel.scope.name",
              "type": "string",
              "value": "test-jaeger-query-api"
            },
            {
              "key": "otel.scope.version",
              "type": "string",
              "value": "1.0.0"
            },
            {
              "key": "otel.status_description",
              "type": "string",
              "value": "success"
            },
            {
              "key": "peer.service",
              "type": "string",
              "value": "test-jaeger-query-api"
            },
            {
              "key": "span.kind",
              "type": "string",
              "value": "server"
            }
          ],
          "logs": [],
          "processID": "p1"
        },
        {
          "traceID": "5611dce1bc9ebed65352d99a027b08ea",
          "spanID": "008421dbbd33a3e9",
          "operationName": "access-mysql",
          "references": [],
          "startTime": 1738726754492421,
          "duration": 100000,
          "tags": [
            {
              "key": "net.peer.ip",
              "type": "string",
              "value": "1.2.3.4"
            },
            {
              "key": "operation.type",
              "type": "string",
              "value": "access-mysql"
            },
            {
              "key": "otel.scope.name",
              "type": "string",
              "value": "test-jaeger-query-api"
            },
            {
              "key": "otel.scope.version",
              "type": "string",
              "value": "1.0.0"
            },
            {
              "key": "otel.status_description",
              "type": "string",
              "value": "success"
            },
            {
              "key": "peer.service",
              "type": "string",
              "value": "test-jaeger-query-api"
            },
            {
              "key": "span.kind",
              "type": "string",
              "value": "server"
            }
          ],
          "logs": [],
          "processID": "p1"
        }
      ],
      "processes": {
        "p1": {
          "serviceName": "test-jaeger-query-api",
          "tags": []
        }
      }
    }
  ],
  "total": 0,
  "limit": 0,
  "offset": 0,
  "errors": []
}
    "#;

    let resp_txt = &res.text().await;
    let resp: Value = serde_json::from_str(resp_txt).unwrap();
    let expected: Value = serde_json::from_str(expected).unwrap();
    assert_eq!(resp, expected);

    // Test `/api/traces` API.
    let res = client
        .get("/v1/jaeger/api/traces?service=test-jaeger-query-api&operation=access-mysql&start=1738726754492421&end=1738726754642422&tags=%7B%22operation.type%22%3A%22access-mysql%22%7D")
        .send()
        .await;
    assert_eq!(StatusCode::OK, res.status());
    let expected = r#"
{
    "data":
    [
        {
            "traceID": "5611dce1bc9ebed65352d99a027b08ea",
            "spans":
            [
                {
                    "traceID": "5611dce1bc9ebed65352d99a027b08ea",
                    "spanID": "ffa03416a7b9ea48",
                    "operationName": "access-redis",
                    "references":
                    [],
                    "startTime": 1738726754492422,
                    "duration": 100000,
                    "tags":
                    [
                        {
                            "key": "net.peer.ip",
                            "type": "string",
                            "value": "1.2.3.4"
                        },
                        {
                            "key": "operation.type",
                            "type": "string",
                            "value": "access-redis"
                        },
                        {
                            "key": "otel.scope.name",
                            "type": "string",
                            "value": "test-jaeger-query-api"
                        },
                        {
                            "key": "otel.scope.version",
                            "type": "string",
                            "value": "1.0.0"
                        },
                        {
                            "key": "otel.status_description",
                            "type": "string",
                            "value": "success"
                        },
                        {
                            "key": "peer.service",
                            "type": "string",
                            "value": "test-jaeger-query-api"
                        },
                        {
                            "key": "span.kind",
                            "type": "string",
                            "value": "server"
                        }
                    ],
                    "logs":
                    [],
                    "processID": "p1"
                },
                {
                    "traceID": "5611dce1bc9ebed65352d99a027b08ea",
                    "spanID": "008421dbbd33a3e9",
                    "operationName": "access-mysql",
                    "references":
                    [],
                    "startTime": 1738726754492421,
                    "duration": 100000,
                    "tags":
                    [
                        {
                            "key": "net.peer.ip",
                            "type": "string",
                            "value": "1.2.3.4"
                        },
                        {
                            "key": "operation.type",
                            "type": "string",
                            "value": "access-mysql"
                        },
                        {
                            "key": "otel.scope.name",
                            "type": "string",
                            "value": "test-jaeger-query-api"
                        },
                        {
                            "key": "otel.scope.version",
                            "type": "string",
                            "value": "1.0.0"
                        },
                        {
                            "key": "otel.status_description",
                            "type": "string",
                            "value": "success"
                        },
                        {
                            "key": "peer.service",
                            "type": "string",
                            "value": "test-jaeger-query-api"
                        },
                        {
                            "key": "span.kind",
                            "type": "string",
                            "value": "server"
                        }
                    ],
                    "logs":
                    [],
                    "processID": "p1"
                }
            ],
            "processes":
            {
                "p1":
                {
                    "serviceName": "test-jaeger-query-api",
                    "tags":
                    []
                }
            }
        }
    ],
    "total": 0,
    "limit": 0,
    "offset": 0,
    "errors":
    []
}
    "#;

    let resp_txt = &res.text().await;
    let resp: Value = serde_json::from_str(resp_txt).unwrap();
    let expected: Value = serde_json::from_str(expected).unwrap();
    assert_eq!(resp, expected);

    guard.remove_all().await;
}

pub async fn test_jaeger_query_api_for_trace_v2(
    store_type: StorageType,
) -> Result<(), Box<dyn std::error::Error>> {
    common_telemetry::init_default_ut_logging();

    let (app, mut guard) =
        setup_test_http_app_with_frontend(store_type, "test_jaeger_query_api_v2").await;
    let client = TestClient::new(app).await;
    let request: ExportTraceServiceRequest = serde_json::from_value(json!({
        "resourceSpans": [{
            "resource": {"attributes": [
                make_string_attr("service.name", "jaeger-v2"),
                make_string_attr("region", "west"),
                make_string_attr("shared", "resource"),
                make_string_attr("nullable", "resource"),
                make_int_attr("count", 7),
                make_int_attr("complex", 7)
            ]},
            "scopeSpans": [{
                "scope": {"name": "v2-scope", "version": "1.0"},
                "spans": [{
                    "traceId": "c05d7a4ec8e1f231f02ed6e8da8655b4",
                    "spanId": "9630f2916e2f7909", "parentSpanId": "8f847259b0f6e1ab",
                    "name": "op", "kind": 2,
                    "startTimeUnixNano": "1736480942444376000",
                    "endTimeUnixNano": "1736480942444499000",
                    "attributes": [
                        make_string_attr("shared", "span"),
                        {"key": "nullable"},
                        make_string_attr("a\"b\\c.d", "escaped"),
                        make_int_attr("http.status_code", 500),
                        make_bool_attr("enabled", true),
                        {"key": "ratio", "value": {"doubleValue": 1.5}},
                        make_string_attr("count", "invalid"),
                        {"key": "complex", "value": {"arrayValue": {"values": [{"intValue":"7"}]}}}
                    ],
                    "events": [{"name": "cache.hit", "timeUnixNano": "1736480942444400000",
                        "attributes": [make_int_attr("event.code", 7)]}],
                    "links": [{"traceId": "cc9e0991a2e63d274984bd44ee669203",
                        "spanId": "8f847259b0f6e1ab"}],
                    "status": {"code": 2, "message": "failure"}
                }, {
                    "traceId": "cc9e0991a2e63d274984bd44ee669203",
                    "spanId": "8f847259b0f6e1ab", "name": "op", "kind": 2,
                    "startTimeUnixNano": "1736480942444376000",
                    "endTimeUnixNano": "1736480942444499000"
                }]
            }]
        }]
    }))?;
    let response = send_req(
        &client,
        vec![
            (
                HeaderName::from_static("content-type"),
                HeaderValue::from_static("application/x-protobuf"),
            ),
            (
                HeaderName::from_static("x-greptime-pipeline-name"),
                HeaderValue::from_static(GREPTIME_INTERNAL_TRACE_PIPELINE_V2_NAME),
            ),
            (
                HeaderName::from_static("x-greptime-trace-table-name"),
                HeaderValue::from_static("jaeger_v2"),
            ),
        ],
        "/v1/otlp/v1/traces",
        request.encode_to_vec(),
        false,
    )
    .await;
    assert_eq!(response.status(), StatusCode::OK);

    for (path, expected) in [
        ("/v1/jaeger/api/services", json!(["jaeger-v2"])),
        (
            "/v1/jaeger/api/operations?service=jaeger-v2",
            json!([{"name":"op", "spanKind":"server"}]),
        ),
        (
            "/v1/jaeger/api/services/jaeger-v2/operations",
            json!(["op"]),
        ),
    ] {
        let response = client
            .get(path)
            .header("x-greptime-trace-table-name", "jaeger_v2")
            .send()
            .await;
        assert_eq!(response.status(), StatusCode::OK);
        let body: Value = serde_json::from_str(&response.text().await)?;
        assert_eq!(body["data"], expected, "{path}: {body}");
    }

    for flushed in [false, true] {
        if flushed {
            let response = client
                .post("/v1/sql")
                .form(&[("sql", "ADMIN FLUSH_TABLE('jaeger_v2')")])
                .send()
                .await;
            assert_eq!(response.status(), StatusCode::OK);
        }
        for (tags, expected) in [
            (json!({"shared":"span"}), 1),
            (json!({"shared":"resource"}), 1),
            (json!({"region":"west"}), 2),
            (json!({"nullable":"resource"}), 2),
            (json!({"count":7}), 2),
            (json!({"complex":7}), 2),
            (json!({"a\"b\\c.d":"escaped"}), 1),
            (
                json!({"http.status_code":500, "enabled":true, "ratio":1.5}),
                1,
            ),
            (json!({"error":true}), 1),
            (json!({"missing":"absent"}), 0),
            (json!({"missing":null}), 2),
            (json!({"count":u64::MAX}), 0),
        ] {
            let url = format!(
                "/v1/jaeger/api/traces?service=jaeger-v2&start=1736480942444376&end=1736480942444500&tags={}",
                encode(&tags.to_string())
            );
            let response = client
                .get(&url)
                .header("user-agent", if flushed { "Grafana" } else { "Jaeger" })
                .header("x-greptime-trace-table-name", "jaeger_v2")
                .send()
                .await;
            let status = response.status();
            let body: Value = serde_json::from_str(&response.text().await)?;
            assert_eq!(status, StatusCode::OK, "{tags}: {body}");
            assert_eq!(
                body["data"].as_array().map_or(0, Vec::len),
                expected,
                "{tags}: {body}"
            );
        }
        let response = client
            .get("/v1/jaeger/api/traces/c05d7a4ec8e1f231f02ed6e8da8655b4")
            .header("x-greptime-trace-table-name", "jaeger_v2")
            .send()
            .await;
        assert_eq!(response.status(), StatusCode::OK);
        let body: Value = serde_json::from_str(&response.text().await)?;
        let process = &body["data"][0]["processes"]["p1"];
        assert_eq!(process["serviceName"], "jaeger-v2");
        assert!(
            process["tags"]
                .as_array()
                .ok_or("Expected process tags")?
                .iter()
                .any(|tag| tag["key"] == "region" && tag["value"] == "west")
        );
        let span = &body["data"][0]["spans"][0];
        assert_eq!(span["startTime"], 1736480942444376u64);
        assert_eq!(span["duration"], 123);
        assert_eq!(
            span["references"],
            json!([
                {"refType":"CHILD_OF", "traceID":"c05d7a4ec8e1f231f02ed6e8da8655b4", "spanID":"8f847259b0f6e1ab"},
                {"refType":"FOLLOWS_FROM", "traceID":"cc9e0991a2e63d274984bd44ee669203", "spanID":"8f847259b0f6e1ab"},
            ])
        );
        assert_eq!(span["logs"][0]["timestamp"], 1736480942444400u64);
        assert!(
            span["logs"][0]["fields"]
                .as_array()
                .ok_or("Expected event fields")?
                .iter()
                .any(|field| field["key"] == "event.code" && field["value"] == 7)
        );
        assert!(
            span["tags"]
                .as_array()
                .ok_or("Expected span tags")?
                .iter()
                .any(|tag| tag["key"] == "http.status_code"
                    && tag["type"] == "int64"
                    && tag["value"] == 500)
        );
    }
    guard.remove_all().await;
    Ok(())
}

pub async fn test_jaeger_search_limit_returns_latest_traces(store_type: StorageType) {
    common_telemetry::init_default_ut_logging();
    let (app, mut guard) =
        setup_test_http_app_with_frontend(store_type, "test_jaeger_search_limit").await;
    let client = TestClient::new(app).await;

    // Twelve single-span traces spread over all trace partitions. The oldest
    // traces get the smallest ids and are written first, so neither id nor
    // write order points at the newest ones.
    let now = Utc::now().timestamp_nanos_opt().unwrap() as u64;
    let traces = (0..12u64)
        .map(|i| {
            let start = now - (60 - i) * 1_000_000_000;
            (format!("{:x}{:031x}", i, i + 1), start)
        })
        .collect::<Vec<_>>();
    let spans = traces
        .iter()
        .map(|(trace_id, start)| {
            json!({
                "traceId": trace_id,
                "spanId": &trace_id[16..],
                "name": "op",
                "kind": 2,
                "startTimeUnixNano": start.to_string(),
                "endTimeUnixNano": (start + 1_000).to_string(),
            })
        })
        .collect::<Vec<_>>();
    let content = json!({
        "resourceSpans": [{
            "resource": {"attributes": [{"key": "service.name", "value": {"stringValue": "svc"}}]},
            "scopeSpans": [{"scope": {"name": "s"}, "spans": spans}],
        }]
    });
    let req: ExportTraceServiceRequest = serde_json::from_value(content).unwrap();
    let res = send_req(
        &client,
        vec![
            (
                HeaderName::from_static("content-type"),
                HeaderValue::from_static("application/x-protobuf"),
            ),
            (
                HeaderName::from_static("x-greptime-pipeline-name"),
                HeaderValue::from_static(GREPTIME_INTERNAL_TRACE_PIPELINE_V1_NAME),
            ),
        ],
        "/v1/otlp/v1/traces",
        req.encode_to_vec(),
        false,
    )
    .await;
    assert_eq!(StatusCode::OK, res.status());

    let mut expected = traces[9..]
        .iter()
        .map(|(trace_id, _)| trace_id.clone())
        .collect::<Vec<_>>();
    expected.sort();
    let path = format!(
        "/v1/jaeger/api/traces?service=svc&operation=op&start={}&end={}&limit=3",
        (now - 120_000_000_000) / 1_000,
        now / 1_000
    );
    for _ in 0..5 {
        let res = client.get(&path).send().await;
        assert_eq!(StatusCode::OK, res.status());
        let resp: Value = serde_json::from_str(&res.text().await).unwrap();
        let mut found = resp["data"]
            .as_array()
            .unwrap()
            .iter()
            .map(|trace| trace["traceID"].as_str().unwrap().to_string())
            .collect::<Vec<_>>();
        found.sort();
        assert_eq!(found, expected);
    }

    // Trace A matches at `now - 30s` and has an unrelated later span at `now - 10s`;
    // Trace B matches at `now - 20s`. Stage 2 must preserve Stage 1 ranking (`B` before `A`).
    let trace_a = "a0000000000000000000000000000001";
    let trace_b = "b0000000000000000000000000000002";
    let rank_req: ExportTraceServiceRequest = serde_json::from_value(json!({
        "resourceSpans": [{
            "resource": {"attributes": [{"key": "service.name", "value": {"stringValue": "svc_rank"}}]},
            "scopeSpans": [{
                "scope": {"name": "s"},
                "spans": [
                    {
                        "traceId": trace_a,
                        "spanId": "0000000000000001",
                        "name": "target",
                        "kind": 2,
                        "startTimeUnixNano": (now - 30_000_000_000).to_string(),
                        "endTimeUnixNano": (now - 30_000_000_000 + 1_000).to_string(),
                    },
                    {
                        "traceId": trace_a,
                        "spanId": "0000000000000002",
                        "name": "unrelated_later",
                        "kind": 2,
                        "startTimeUnixNano": (now - 10_000_000_000).to_string(),
                        "endTimeUnixNano": (now - 10_000_000_000 + 1_000).to_string(),
                    },
                    {
                        "traceId": trace_b,
                        "spanId": "0000000000000003",
                        "name": "target",
                        "kind": 2,
                        "startTimeUnixNano": (now - 20_000_000_000).to_string(),
                        "endTimeUnixNano": (now - 20_000_000_000 + 1_000).to_string(),
                    },
                ],
            }],
        }]
    }))
    .unwrap();
    let res = send_req(
        &client,
        vec![
            (
                HeaderName::from_static("content-type"),
                HeaderValue::from_static("application/x-protobuf"),
            ),
            (
                HeaderName::from_static("x-greptime-pipeline-name"),
                HeaderValue::from_static(GREPTIME_INTERNAL_TRACE_PIPELINE_V1_NAME),
            ),
        ],
        "/v1/otlp/v1/traces",
        rank_req.encode_to_vec(),
        false,
    )
    .await;
    assert_eq!(StatusCode::OK, res.status());

    for user_agent in ["Jaeger", "Grafana"] {
        for (limit, expected_order) in [(1, vec![trace_b]), (2, vec![trace_b, trace_a])] {
            let rank_path = format!(
                "/v1/jaeger/api/traces?service=svc_rank&operation=target&start={}&end={}&limit={limit}",
                (now - 60_000_000_000) / 1_000,
                now / 1_000
            );
            let res = client
                .get(&rank_path)
                .header("user-agent", user_agent)
                .send()
                .await;
            assert_eq!(StatusCode::OK, res.status());
            let resp: Value = serde_json::from_str(&res.text().await).unwrap();
            let found = resp["data"]
                .as_array()
                .unwrap()
                .iter()
                .map(|trace| trace["traceID"].as_str().unwrap())
                .collect::<Vec<_>>();
            assert_eq!(
                found, expected_order,
                "user_agent={user_agent} limit={limit}"
            );
        }
    }

    guard.remove_all().await;
}

pub async fn test_jaeger_query_api_for_trace_v1(store_type: StorageType) {
    common_telemetry::init_default_ut_logging();
    let (app, mut guard) =
        setup_test_http_app_with_frontend(store_type, "test_jaeger_query_api_v1").await;

    let client = TestClient::new(app).await;

    // Test empty response for `/api/services` API before writing any traces.
    let res = client.get("/v1/jaeger/api/services").send().await;
    assert_eq!(StatusCode::OK, res.status());
    let expected = r#"
    {
        "data": null,
        "total": 0,
        "limit": 0,
        "offset": 0,
        "errors": []
    }
    "#;
    let resp: Value = serde_json::from_str(&res.text().await).unwrap();
    let expected: Value = serde_json::from_str(expected).unwrap();
    assert_eq!(resp, expected);

    let content = r#"
    {
        "resourceSpans": [
            {
                "resource": {
                    "attributes": [
                        {
                            "key": "service.name",
                            "value": {
                                "stringValue": "test-jaeger-query-api"
                            }
                        }
                    ]
                },
                "scopeSpans": [
                    {
                        "scope": {
                        "name": "test-jaeger-query-api",
                        "version": "1.0.0"
                        },
                        "spans": [
                            {
                                "traceId": "5611dce1bc9ebed65352d99a027b08ea",
                                "spanId": "008421dbbd33a3e9",
                                "name": "access-mysql",
                                "kind": 2,
                                "startTimeUnixNano": "1738726754492421000",
                                "endTimeUnixNano": "1738726754592421000",
                                "attributes": [
                                    {
                                        "key": "operation.type",
                                        "value": {
                                        "stringValue": "access-mysql"
                                        }
                                    },
                                    {
                                        "key": "net.peer.ip",
                                        "value": {
                                        "stringValue": "1.2.3.4"
                                        }
                                    },
                                    {
                                        "key": "peer.service",
                                        "value": {
                                        "stringValue": "test-jaeger-query-api"
                                        }
                                    }
                                ],
                                "status": {
                                    "message": "success",
                                    "code": 0
                                }
                            }
                        ]
                    },
                    {
                        "scope": {
                        "name": "test-jaeger-query-api",
                        "version": "1.0.0"
                        },
                        "spans": [
                            {
                                "traceId": "5611dce1bc9ebed65352d99a027b08ea",
                                "spanId": "ffa03416a7b9ea48",
                                "name": "access-redis",
                                "kind": 2,
                                "startTimeUnixNano": "1738726754492422000",
                                "endTimeUnixNano": "1738726754592422000",
                                "attributes": [
                                    {
                                        "key": "operation.type",
                                        "value": {
                                        "stringValue": "access-redis"
                                        }
                                    },
                                    {
                                        "key": "net.peer.ip",
                                        "value": {
                                        "stringValue": "1.2.3.4"
                                        }
                                    },
                                    {
                                        "key": "peer.service",
                                        "value": {
                                        "stringValue": "test-jaeger-query-api"
                                        }
                                    }
                                ],
                                "status": {
                                    "message": "success",
                                    "code": 0
                                }
                            }
                        ]
                    },
                    {
                        "scope": {
                        "name": "test-jaeger-get-operations",
                        "version": "1.0.0"
                        },
                        "spans": [
                            {
                                "traceId": "5611dce1bc9ebed65352d99a027b08ff",
                                "spanId": "ffa03416a7b9ea48",
                                "name": "access-pg",
                                "kind": 2,
                                "startTimeUnixNano": "1738726754492422000",
                                "endTimeUnixNano": "1738726754592422000",
                                "attributes": [
                                    {
                                        "key": "operation.type",
                                        "value": {
                                        "stringValue": "access-pg"
                                        }
                                    }
                                ],
                                "status": {
                                    "message": "success",
                                    "code": 0
                                }
                            }
                        ]
                    },
                    {
                        "scope": {
                        "name": "test-jaeger-find-traces",
                        "version": "1.0.0"
                        },
                        "spans": [
                            {
                                "traceId": "5611dce1bc9ebed65352d99a027b08fa",
                                "spanId": "ffa03416a7b9ea49",
                                "name": "access-pg",
                                "kind": 2,
                                "startTimeUnixNano": "1738726754492423000",
                                "endTimeUnixNano": "1738726754592423000",
                                "attributes": [
                                    {
                                        "key": "operation.type",
                                        "value": {
                                        "stringValue": "access-pg"
                                        }
                                    }
                                ],
                                "status": {
                                    "message": "success",
                                    "code": 0
                                }
                            }
                        ]
                    },
                    {
                        "scope": {
                        "name": "test-jaeger-grafana-ua",
                        "version": "1.0.0"
                        },
                        "spans": [
                            {
                                "traceId": "5611dce1bc9ebed65352d99a027b08fb",
                                "spanId": "ffa03416a7b9ea50",
                                "name": "access-span-1",
                                "kind": 2,
                                "startTimeUnixNano": "1738726754600000000",
                                "endTimeUnixNano": "1738726754700000000",
                                "attributes": [
                                    {
                                        "key": "operation.type",
                                        "value": {
                                        "stringValue": "access-span-1"
                                        }
                                    }
                                ],
                                "status": {
                                    "message": "success",
                                    "code": 0
                                }
                            },
                            {
                                "traceId": "5611dce1bc9ebed65352d99a027b08fb",
                                "spanId": "ffa03416a7b9ea51",
                                "name": "access-span-2",
                                "kind": 2,
                                "startTimeUnixNano": "1738726754600001000",
                                "endTimeUnixNano": "1738726754700001000",
                                "attributes": [
                                    {
                                        "key": "operation.type",
                                        "value": {
                                        "stringValue": "access-span-2"
                                        }
                                    }
                                ],
                                "status": {
                                    "message": "success",
                                    "code": 0
                                }
                            },
                            {
                                "traceId": "5611dce1bc9ebed65352d99a027b08fb",
                                "spanId": "ffa03416a7b9ea52",
                                "name": "access-span-3",
                                "kind": 2,
                                "startTimeUnixNano": "1738726754600002000",
                                "endTimeUnixNano": "1738726754700002000",
                                "attributes": [
                                    {
                                        "key": "operation.type",
                                        "value": {
                                        "stringValue": "access-span-3"
                                        }
                                    }
                                ],
                                "status": {
                                    "message": "success",
                                    "code": 0
                                }
                            },
                            {
                                "traceId": "5611dce1bc9ebed65352d99a027b08fb",
                                "spanId": "ffa03416a7b9ea53",
                                "name": "access-span-4",
                                "kind": 2,
                                "startTimeUnixNano": "1738726754600003000",
                                "endTimeUnixNano": "1738726754700003000",
                                "attributes": [
                                    {
                                        "key": "operation.type",
                                        "value": {
                                        "stringValue": "access-span-4"
                                        }
                                    }
                                ],
                                "status": {
                                    "message": "success",
                                    "code": 0
                                }
                            }
                        ]
                    }
                ],
                "schemaUrl": "https://opentelemetry.io/schemas/1.4.0"
            }
        ]
    }
    "#;

    let mut req: ExportTraceServiceRequest = serde_json::from_str(content).unwrap();
    // The fixture is written against a fixed base instant. Move it next to now:
    // this table is created with `ttl=7d`, and stale spans would be dropped as
    // expired the moment they are flushed into SST files.
    let now = Utc::now().timestamp_nanos_opt().unwrap() as u64;
    let delta_micros = (now / 1_000) as i64 - 60_000_000 - JAEGER_V1_FIXTURE_BASE_MICROS as i64;
    let delta_nanos = delta_micros * 1_000;
    for span in req.resource_spans.iter_mut() {
        for scope_span in span.scope_spans.iter_mut() {
            for span in scope_span.spans.iter_mut() {
                span.start_time_unix_nano = (span.start_time_unix_nano as i64 + delta_nanos) as u64;
                span.end_time_unix_nano = (span.end_time_unix_nano as i64 + delta_nanos) as u64;
            }
            // `/api/operations` is queried without a time range, so these spans
            // stay pinned to the last few seconds.
            if scope_span.scope.as_ref().unwrap().name == "test-jaeger-get-operations" {
                for span in scope_span.spans.iter_mut() {
                    span.start_time_unix_nano = now - 5_000_000_000; // 5 seconds ago
                    span.end_time_unix_nano = now;
                }
            }
        }
    }
    let body = req.encode_to_vec();

    let trace_table_name = "mytable";
    // write traces data.
    let res = send_req(
        &client,
        vec![
            (
                HeaderName::from_static("content-type"),
                HeaderValue::from_static("application/x-protobuf"),
            ),
            (
                HeaderName::from_static("x-greptime-log-pipeline-name"),
                HeaderValue::from_static(GREPTIME_INTERNAL_TRACE_PIPELINE_V1_NAME),
            ),
            (
                HeaderName::from_static("x-greptime-hints"),
                HeaderValue::from_static("ttl=7d"),
            ),
            (
                HeaderName::from_static("x-greptime-trace-table-name"),
                HeaderValue::from_static(trace_table_name),
            ),
        ],
        "/v1/otlp/v1/traces",
        body.clone(),
        false,
    )
    .await;
    assert_eq!(StatusCode::OK, res.status());

    let trace_table_sql = "[[\"mytable\",\"CREATE TABLE IF NOT EXISTS \\\"mytable\\\" (\\n  \\\"timestamp\\\" TIMESTAMP(9) NOT NULL,\\n  \\\"timestamp_end\\\" TIMESTAMP(9) NULL COMPRESSION WITH(encoding = 'delta_binary_packed', type = 'zstd'),\\n  \\\"duration_nano\\\" BIGINT NULL,\\n  \\\"parent_span_id\\\" STRING NULL SKIPPING INDEX WITH(false_positive_rate = '0.01', granularity = '10240', type = 'BLOOM') COMPRESSION WITH(encoding = 'plain', page_size = '64KiB', type = 'zstd'),\\n  \\\"trace_id\\\" STRING NULL SKIPPING INDEX WITH(false_positive_rate = '0.01', granularity = '10240', type = 'BLOOM'),\\n  \\\"span_id\\\" STRING NULL COMPRESSION WITH(encoding = 'plain', page_size = '64KiB', type = 'zstd'),\\n  \\\"span_kind\\\" STRING NULL,\\n  \\\"span_name\\\" STRING NULL SKIPPING INDEX WITH(false_positive_rate = '0.01', granularity = '10240', type = 'BLOOM'),\\n  \\\"span_status_code\\\" STRING NULL,\\n  \\\"span_status_message\\\" STRING NULL,\\n  \\\"trace_state\\\" STRING NULL,\\n  \\\"scope_name\\\" STRING NULL,\\n  \\\"scope_version\\\" STRING NULL,\\n  \\\"service_name\\\" STRING NULL,\\n  \\\"span_attributes.operation.type\\\" STRING NULL,\\n  \\\"span_attributes.net.peer.ip\\\" STRING NULL,\\n  \\\"span_attributes.peer.service\\\" STRING NULL,\\n  \\\"span_events\\\" JSON NULL,\\n  \\\"span_links\\\" JSON NULL,\\n  TIME INDEX (\\\"timestamp\\\"),\\n  PRIMARY KEY (\\\"service_name\\\")\\n)\\nPARTITION ON COLUMNS (\\\"trace_id\\\") (\\n  \\\"trace_id\\\" < '1',\\n  \\\"trace_id\\\" >= '1' AND \\\"trace_id\\\" < '2',\\n  \\\"trace_id\\\" >= '2' AND \\\"trace_id\\\" < '3',\\n  \\\"trace_id\\\" >= '3' AND \\\"trace_id\\\" < '4',\\n  \\\"trace_id\\\" >= '4' AND \\\"trace_id\\\" < '5',\\n  \\\"trace_id\\\" >= '5' AND \\\"trace_id\\\" < '6',\\n  \\\"trace_id\\\" >= '6' AND \\\"trace_id\\\" < '7',\\n  \\\"trace_id\\\" >= '7' AND \\\"trace_id\\\" < '8',\\n  \\\"trace_id\\\" >= '8' AND \\\"trace_id\\\" < '9',\\n  \\\"trace_id\\\" >= '9' AND \\\"trace_id\\\" < 'a',\\n  \\\"trace_id\\\" >= 'a' AND \\\"trace_id\\\" < 'b',\\n  \\\"trace_id\\\" >= 'b' AND \\\"trace_id\\\" < 'c',\\n  \\\"trace_id\\\" >= 'c' AND \\\"trace_id\\\" < 'd',\\n  \\\"trace_id\\\" >= 'd' AND \\\"trace_id\\\" < 'e',\\n  \\\"trace_id\\\" >= 'e' AND \\\"trace_id\\\" < 'f',\\n  \\\"trace_id\\\" >= 'f'\\n)\\nENGINE=mito\\nWITH(\\n  'comment' = 'Created on insertion',\\n  append_mode = 'true',\\n  'greptime.semantic.entity.service.id' = 'service_name',\\n  'greptime.semantic.pipeline' = 'greptime_trace_v1',\\n  'greptime.semantic.signal_type' = 'trace',\\n  'greptime.semantic.source' = 'opentelemetry',\\n  'greptime.semantic.trace.conventions' = 'https://opentelemetry.io/schemas/1.4.0',\\n  table_data_model = 'greptime_trace_v1',\\n  ttl = '7days'\\n)\"]]";
    validate_data(
        "trace_v1_create_table",
        &client,
        "show create table mytable;",
        trace_table_sql,
    )
    .await;

    let trace_meta_table_sql = "[[\"mytable_services\",\"CREATE TABLE IF NOT EXISTS \\\"mytable_services\\\" (\\n  \\\"timestamp\\\" TIMESTAMP(9) NOT NULL,\\n  \\\"service_name\\\" STRING NULL,\\n  TIME INDEX (\\\"timestamp\\\"),\\n  PRIMARY KEY (\\\"service_name\\\")\\n)\\n\\nENGINE=mito\\nWITH(\\n  'comment' = 'Created on insertion',\\n  append_mode = 'false'\\n)\"]]";
    validate_data(
        "trace_v1_create_meta_table",
        &client,
        "show create table mytable_services;",
        trace_meta_table_sql,
    )
    .await;

    // Test `/api/services` API.
    let res = client
        .get("/v1/jaeger/api/services")
        .header("x-greptime-trace-table-name", trace_table_name)
        .send()
        .await;
    assert_eq!(StatusCode::OK, res.status());
    let expected = r#"
    {
        "data": [
            "test-jaeger-query-api"
        ],
        "total": 1,
        "limit": 0,
        "offset": 0,
        "errors": []
    }
    "#;
    let resp: Value = serde_json::from_str(&res.text().await).unwrap();
    let expected: Value =
        serde_json::from_str(&shift_fixture_micros(expected, delta_micros)).unwrap();
    assert_eq!(resp, expected);

    // Test `/api/operations` API.
    let res = client
        .get("/v1/jaeger/api/operations?service=test-jaeger-query-api")
        .header("x-greptime-trace-table-name", trace_table_name)
        .send()
        .await;
    assert_eq!(StatusCode::OK, res.status());
    let expected = r#"
    {
        "data": [
            {
                "name": "access-mysql",
                "spanKind": "server"
            },
            {
                "name": "access-pg",
                "spanKind": "server"
            },
            {
                "name": "access-redis",
                "spanKind": "server"
            },
            {
                "name": "access-span-1",
                "spanKind": "server"
            },
            {
                "name": "access-span-2",
                "spanKind": "server"
            },
            {
                "name": "access-span-3",
                "spanKind": "server"
            },
            {
                "name": "access-span-4",
                "spanKind": "server"
            }
        ],
        "total": 7,
        "limit": 0,
        "offset": 0,
        "errors": []
    }
    "#;
    let resp: Value = serde_json::from_str(&res.text().await).unwrap();
    let expected: Value =
        serde_json::from_str(&shift_fixture_micros(expected, delta_micros)).unwrap();
    assert_eq!(resp, expected);

    // Test `/api/services/{service_name}/operations` API.
    let res = client
        .get(&shift_fixture_micros("/v1/jaeger/api/services/test-jaeger-query-api/operations?start=1738726754492421&end=1738726754642422", delta_micros))
        .header("x-greptime-trace-table-name", trace_table_name)
        .send()
        .await;
    assert_eq!(StatusCode::OK, res.status());
    let expected = r#"
    {
        "data": [
            "access-mysql",
            "access-pg",
            "access-redis",
            "access-span-1",
            "access-span-2",
            "access-span-3",
            "access-span-4"
        ],
        "total": 7,
        "limit": 0,
        "offset": 0,
        "errors": []
    }
    "#;
    let resp: Value = serde_json::from_str(&res.text().await).unwrap();
    let expected: Value =
        serde_json::from_str(&shift_fixture_micros(expected, delta_micros)).unwrap();
    assert_eq!(resp, expected);

    // Test `/api/traces/{trace_id}` API without start and end.
    let res = client
        .get("/v1/jaeger/api/traces/5611dce1bc9ebed65352d99a027b08ea")
        .header("x-greptime-trace-table-name", trace_table_name)
        .send()
        .await;
    assert_eq!(StatusCode::OK, res.status());
    let expected = r#"{
  "data": [
    {
      "traceID": "5611dce1bc9ebed65352d99a027b08ea",
      "spans": [
        {
          "traceID": "5611dce1bc9ebed65352d99a027b08ea",
          "spanID": "ffa03416a7b9ea48",
          "operationName": "access-redis",
          "references": [],
          "startTime": 1738726754492422,
          "duration": 100000,
          "tags": [
            {
              "key": "net.peer.ip",
              "type": "string",
              "value": "1.2.3.4"
            },
            {
              "key": "operation.type",
              "type": "string",
              "value": "access-redis"
            },
            {
              "key": "otel.scope.name",
              "type": "string",
              "value": "test-jaeger-query-api"
            },
            {
              "key": "otel.scope.version",
              "type": "string",
              "value": "1.0.0"
            },
            {
              "key": "otel.status_description",
              "type": "string",
              "value": "success"
            },
            {
              "key": "peer.service",
              "type": "string",
              "value": "test-jaeger-query-api"
            },
            {
              "key": "span.kind",
              "type": "string",
              "value": "server"
            }
          ],
          "logs": [],
          "processID": "p1"
        },
        {
          "traceID": "5611dce1bc9ebed65352d99a027b08ea",
          "spanID": "008421dbbd33a3e9",
          "operationName": "access-mysql",
          "references": [],
          "startTime": 1738726754492421,
          "duration": 100000,
          "tags": [
            {
              "key": "net.peer.ip",
              "type": "string",
              "value": "1.2.3.4"
            },
            {
              "key": "operation.type",
              "type": "string",
              "value": "access-mysql"
            },
            {
              "key": "otel.scope.name",
              "type": "string",
              "value": "test-jaeger-query-api"
            },
            {
              "key": "otel.scope.version",
              "type": "string",
              "value": "1.0.0"
            },
            {
              "key": "otel.status_description",
              "type": "string",
              "value": "success"
            },
            {
              "key": "peer.service",
              "type": "string",
              "value": "test-jaeger-query-api"
            },
            {
              "key": "span.kind",
              "type": "string",
              "value": "server"
            }
          ],
          "logs": [],
          "processID": "p1"
        }
      ],
      "processes": {
        "p1": {
          "serviceName": "test-jaeger-query-api",
          "tags": []
        }
      }
    }
  ],
  "total": 0,
  "limit": 0,
  "offset": 0,
  "errors": []
}
"#;

    let resp: Value = serde_json::from_str(&res.text().await).unwrap();
    let expected: Value =
        serde_json::from_str(&shift_fixture_micros(expected, delta_micros)).unwrap();
    assert_eq!(resp, expected);

    // Replay the same lookup against SST files: `trace_id` and `service_name`
    // carry BLOOM skipping indexes whose puffin files only exist after a flush,
    // and `span_events` / `span_links` are JSON columns.
    flush_table(&client, trace_table_name).await;
    let res = client
        .get("/v1/jaeger/api/traces/5611dce1bc9ebed65352d99a027b08ea")
        .header("x-greptime-trace-table-name", trace_table_name)
        .send()
        .await;
    assert_eq!(StatusCode::OK, res.status());
    let resp: Value = serde_json::from_str(&res.text().await).unwrap();
    assert_eq!(resp, expected);

    // Test `/api/traces/{trace_id}` API with start and end in microseconds.
    let res = client
        .get(&shift_fixture_micros("/v1/jaeger/api/traces/5611dce1bc9ebed65352d99a027b08ea?start=1738726754492421&end=1738726754642422", delta_micros))
        .header("x-greptime-trace-table-name", trace_table_name)
        .send()
        .await;
    assert_eq!(StatusCode::OK, res.status());
    let expected = r#"{
  "data": [
    {
      "traceID": "5611dce1bc9ebed65352d99a027b08ea",
      "spans": [
        {
          "traceID": "5611dce1bc9ebed65352d99a027b08ea",
          "spanID": "ffa03416a7b9ea48",
          "operationName": "access-redis",
          "references": [],
          "startTime": 1738726754492422,
          "duration": 100000,
          "tags": [
            {
              "key": "net.peer.ip",
              "type": "string",
              "value": "1.2.3.4"
            },
            {
              "key": "operation.type",
              "type": "string",
              "value": "access-redis"
            },
            {
              "key": "otel.scope.name",
              "type": "string",
              "value": "test-jaeger-query-api"
            },
            {
              "key": "otel.scope.version",
              "type": "string",
              "value": "1.0.0"
            },
            {
              "key": "otel.status_description",
              "type": "string",
              "value": "success"
            },
            {
              "key": "peer.service",
              "type": "string",
              "value": "test-jaeger-query-api"
            },
            {
              "key": "span.kind",
              "type": "string",
              "value": "server"
            }
          ],
          "logs": [],
          "processID": "p1"
        },
        {
          "traceID": "5611dce1bc9ebed65352d99a027b08ea",
          "spanID": "008421dbbd33a3e9",
          "operationName": "access-mysql",
          "references": [],
          "startTime": 1738726754492421,
          "duration": 100000,
          "tags": [
            {
              "key": "net.peer.ip",
              "type": "string",
              "value": "1.2.3.4"
            },
            {
              "key": "operation.type",
              "type": "string",
              "value": "access-mysql"
            },
            {
              "key": "otel.scope.name",
              "type": "string",
              "value": "test-jaeger-query-api"
            },
            {
              "key": "otel.scope.version",
              "type": "string",
              "value": "1.0.0"
            },
            {
              "key": "otel.status_description",
              "type": "string",
              "value": "success"
            },
            {
              "key": "peer.service",
              "type": "string",
              "value": "test-jaeger-query-api"
            },
            {
              "key": "span.kind",
              "type": "string",
              "value": "server"
            }
          ],
          "logs": [],
          "processID": "p1"
        }
      ],
      "processes": {
        "p1": {
          "serviceName": "test-jaeger-query-api",
          "tags": []
        }
      }
    }
  ],
  "total": 0,
  "limit": 0,
  "offset": 0,
  "errors": []
}
"#;

    let resp: Value = serde_json::from_str(&res.text().await).unwrap();
    let expected: Value =
        serde_json::from_str(&shift_fixture_micros(expected, delta_micros)).unwrap();
    assert_eq!(resp, expected);

    // Test `/api/traces/{trace_id}` API for non-existent trace.
    let res = client
        .get(&shift_fixture_micros(
            "/v1/jaeger/api/traces/0000000000000000000000000000dead",
            delta_micros,
        ))
        .header("x-greptime-trace-table-name", trace_table_name)
        .send()
        .await;
    assert_eq!(StatusCode::NOT_FOUND, res.status());
    let expected = r#"{
  "data": null,
  "total": 0,
  "limit": 0,
  "offset": 0,
  "errors": [
    {
      "code": 404,
      "msg": "trace not found"
    }
  ]
}
"#;
    let resp: Value = serde_json::from_str(&res.text().await).unwrap();
    let expected: Value =
        serde_json::from_str(&shift_fixture_micros(expected, delta_micros)).unwrap();
    assert_eq!(resp, expected);

    // Test `/api/traces` API.
    let res = client
        .get(&shift_fixture_micros("/v1/jaeger/api/traces?service=test-jaeger-query-api&operation=access-mysql&start=1738726754492421&end=1738726754642422&tags=%7B%22operation.type%22%3A%22access-mysql%22%7D", delta_micros))
        .header("x-greptime-trace-table-name", trace_table_name)
        .send()
        .await;
    assert_eq!(StatusCode::OK, res.status());
    let expected = r#"
 {
    "data": [
        {
            "traceID": "5611dce1bc9ebed65352d99a027b08ea",
            "spans": [
                {
                    "traceID": "5611dce1bc9ebed65352d99a027b08ea",
                    "spanID": "ffa03416a7b9ea48",
                    "operationName": "access-redis",
                    "references": [],
                    "startTime": 1738726754492422,
                    "duration": 100000,
                    "tags": [
                        {
                            "key": "net.peer.ip",
                            "type": "string",
                            "value": "1.2.3.4"
                        },
                        {
                            "key": "operation.type",
                            "type": "string",
                            "value": "access-redis"
                        },
                        {
                            "key": "otel.scope.name",
                            "type": "string",
                            "value": "test-jaeger-query-api"
                        },
                        {
                            "key": "otel.scope.version",
                            "type": "string",
                            "value": "1.0.0"
                        },
                        {
                            "key": "otel.status_description",
                            "type": "string",
                            "value": "success"
                        },
                        {
                            "key": "peer.service",
                            "type": "string",
                            "value": "test-jaeger-query-api"
                        },
                        {
                            "key": "span.kind",
                            "type": "string",
                            "value": "server"
                        }
                    ],
                    "logs": [],
                    "processID": "p1"
                },
                {
                    "traceID": "5611dce1bc9ebed65352d99a027b08ea",
                    "spanID": "008421dbbd33a3e9",
                    "operationName": "access-mysql",
                    "references": [],
                    "startTime": 1738726754492421,
                    "duration": 100000,
                    "tags": [
                        {
                            "key": "net.peer.ip",
                            "type": "string",
                            "value": "1.2.3.4"
                        },
                        {
                            "key": "operation.type",
                            "type": "string",
                            "value": "access-mysql"
                        },
                        {
                            "key": "otel.scope.name",
                            "type": "string",
                            "value": "test-jaeger-query-api"
                        },
                        {
                            "key": "otel.scope.version",
                            "type": "string",
                            "value": "1.0.0"
                        },
                        {
                            "key": "otel.status_description",
                            "type": "string",
                            "value": "success"
                        },
                        {
                            "key": "peer.service",
                            "type": "string",
                            "value": "test-jaeger-query-api"
                        },
                        {
                            "key": "span.kind",
                            "type": "string",
                            "value": "server"
                        }
                    ],
                    "logs": [],
                    "processID": "p1"
                }
            ],
            "processes": {
                "p1": {
                    "serviceName": "test-jaeger-query-api",
                    "tags": []
                }
            }
        }
    ],
    "total": 0,
    "limit": 0,
    "offset": 0,
    "errors": []
}
    "#;

    let resp: Value = serde_json::from_str(&res.text().await).unwrap();
    let expected: Value =
        serde_json::from_str(&shift_fixture_micros(expected, delta_micros)).unwrap();
    assert_eq!(resp, expected);

    // Test `/api/traces` API with tags.
    // 1. first query without tags, get 2 results
    let res = client
            .get(&shift_fixture_micros("/v1/jaeger/api/traces?service=test-jaeger-query-api&start=1738726754492422&end=1738726754592422", delta_micros))
            .header("x-greptime-trace-table-name", trace_table_name)
            .send()
            .await;
    assert_eq!(StatusCode::OK, res.status());

    let expected = r#"
{"data":[{"processes":{"p1":{"serviceName":"test-jaeger-query-api","tags":[]}},"spans":[{"duration":100000,"logs":[],"operationName":"access-pg","processID":"p1","references":[],"spanID":"ffa03416a7b9ea49","startTime":1738726754492423,"tags":[{"key":"operation.type","type":"string","value":"access-pg"},{"key":"otel.scope.name","type":"string","value":"test-jaeger-find-traces"},{"key":"otel.scope.version","type":"string","value":"1.0.0"},{"key":"otel.status_description","type":"string","value":"success"},{"key":"span.kind","type":"string","value":"server"}],"traceID":"5611dce1bc9ebed65352d99a027b08fa"}],"traceID":"5611dce1bc9ebed65352d99a027b08fa"},{"processes":{"p1":{"serviceName":"test-jaeger-query-api","tags":[]}},"spans":[{"duration":100000,"logs":[],"operationName":"access-redis","processID":"p1","references":[],"spanID":"ffa03416a7b9ea48","startTime":1738726754492422,"tags":[{"key":"net.peer.ip","type":"string","value":"1.2.3.4"},{"key":"operation.type","type":"string","value":"access-redis"},{"key":"otel.scope.name","type":"string","value":"test-jaeger-query-api"},{"key":"otel.scope.version","type":"string","value":"1.0.0"},{"key":"otel.status_description","type":"string","value":"success"},{"key":"peer.service","type":"string","value":"test-jaeger-query-api"},{"key":"span.kind","type":"string","value":"server"}],"traceID":"5611dce1bc9ebed65352d99a027b08ea"}],"traceID":"5611dce1bc9ebed65352d99a027b08ea"}],"errors":[],"limit":0,"offset":0,"total":0}
    "#;

    let resp: Value = serde_json::from_str(&res.text().await).unwrap();
    let expected: Value =
        serde_json::from_str(&shift_fixture_micros(expected, delta_micros)).unwrap();
    assert_eq!(resp, expected);

    // 2. second query with tags, get 1 result
    let res = client
.get(&shift_fixture_micros("/v1/jaeger/api/traces?service=test-jaeger-query-api&start=1738726754492422&end=1738726754592422&tags=%7B%22operation.type%22%3A%22access-pg%22%7D", delta_micros))
.header("x-greptime-trace-table-name", trace_table_name)
.send()
.await;
    assert_eq!(StatusCode::OK, res.status());

    let expected = r#"
{"data":[{"processes":{"p1":{"serviceName":"test-jaeger-query-api","tags":[]}},"spans":[{"duration":100000,"logs":[],"operationName":"access-pg","processID":"p1","references":[],"spanID":"ffa03416a7b9ea49","startTime":1738726754492423,"tags":[{"key":"operation.type","type":"string","value":"access-pg"},{"key":"otel.scope.name","type":"string","value":"test-jaeger-find-traces"},{"key":"otel.scope.version","type":"string","value":"1.0.0"},{"key":"otel.status_description","type":"string","value":"success"},{"key":"span.kind","type":"string","value":"server"}],"traceID":"5611dce1bc9ebed65352d99a027b08fa"}],"traceID":"5611dce1bc9ebed65352d99a027b08fa"}],"errors":[],"limit":0,"offset":0,"total":0}
"#;

    let resp: Value = serde_json::from_str(&res.text().await).unwrap();
    let expected: Value =
        serde_json::from_str(&shift_fixture_micros(expected, delta_micros)).unwrap();
    assert_eq!(resp, expected);

    // Test `/api/traces` API with Grafana User-Agent.
    // When user agent is Grafana, only return at most 3 spans per trace (earliest by timestamp).
    // Trace `5611dce1bc9ebed65352d99a027b08fb` has 4 spans, so only 3 should be returned.
    let res = client
        .get(&shift_fixture_micros("/v1/jaeger/api/traces?service=test-jaeger-query-api&start=1738726754600000&end=1738726754700004", delta_micros))
        .header("x-greptime-trace-table-name", trace_table_name)
        .header("User-Agent", "Grafana/8.0.0")
        .send()
        .await;
    assert_eq!(StatusCode::OK, res.status());

    let resp: Value = serde_json::from_str(&res.text().await).unwrap();
    // Verify that the trace has exactly 3 spans (limited by Grafana user agent)
    let data = resp.get("data").unwrap().as_array().unwrap();
    assert_eq!(data.len(), 1, "Expected 1 trace");
    let trace = &data[0];
    assert_eq!(
        trace.get("traceID").unwrap().as_str().unwrap(),
        "5611dce1bc9ebed65352d99a027b08fb"
    );
    let spans = trace.get("spans").unwrap().as_array().unwrap();
    assert_eq!(
        spans.len(),
        3,
        "Expected 3 spans (limited by Grafana user agent), got {}",
        spans.len()
    );
    // Verify that the 3 earliest spans are returned (by timestamp ascending)
    let span_names: Vec<&str> = spans
        .iter()
        .map(|s| s.get("operationName").unwrap().as_str().unwrap())
        .collect();
    assert!(
        span_names.contains(&"access-span-1"),
        "Expected access-span-1 in spans"
    );
    assert!(
        span_names.contains(&"access-span-2"),
        "Expected access-span-2 in spans"
    );
    assert!(
        span_names.contains(&"access-span-3"),
        "Expected access-span-3 in spans"
    );
    assert!(
        !span_names.contains(&"access-span-4"),
        "access-span-4 should NOT be in spans (4th span)"
    );

    // Test `/api/traces` API without User-Agent (default behavior).
    // All 4 spans should be returned for the trace.
    let res = client
        .get(&shift_fixture_micros("/v1/jaeger/api/traces?service=test-jaeger-query-api&start=1738726754600000&end=1738726754700004", delta_micros))
        .header("x-greptime-trace-table-name", trace_table_name)
        .send()
        .await;
    assert_eq!(StatusCode::OK, res.status());

    let resp: Value = serde_json::from_str(&res.text().await).unwrap();
    let data = resp.get("data").unwrap().as_array().unwrap();
    assert_eq!(data.len(), 1, "Expected 1 trace");
    let trace = &data[0];
    let spans = trace.get("spans").unwrap().as_array().unwrap();
    assert_eq!(
        spans.len(),
        4,
        "Expected 4 spans (no user agent limit), got {}",
        spans.len()
    );

    // Test `/api/traces` API with Jaeger User-Agent (should return all spans like default).
    let res = client
        .get(&shift_fixture_micros("/v1/jaeger/api/traces?service=test-jaeger-query-api&start=1738726754600000&end=1738726754700004", delta_micros))
        .header("x-greptime-trace-table-name", trace_table_name)
        .header("User-Agent", "Jaeger-Query/1.0.0")
        .send()
        .await;
    assert_eq!(StatusCode::OK, res.status());

    let resp: Value = serde_json::from_str(&res.text().await).unwrap();
    let data = resp.get("data").unwrap().as_array().unwrap();
    assert_eq!(data.len(), 1, "Expected 1 trace");
    let trace = &data[0];
    let spans = trace.get("spans").unwrap().as_array().unwrap();
    assert_eq!(
        spans.len(),
        4,
        "Expected 4 spans (Jaeger user agent, no limit), got {}",
        spans.len()
    );

    guard.remove_all().await;
}

#[apply(both_deployment_cases)]
async fn test_opentsdb_skip_wal(distributed: bool) {
    let cases = vec![HttpWalCase::new(
        "OpenTSDB",
        "/v1/opentsdb/api/put",
        "application/json",
        r#"{"metric":"wal_tsdb","timestamp":1700000000,"value":1,"tags":{"host":"a"}}"#,
    )];
    check_http_skip_wal("opentsdb", &cases, distributed).await;
}

pub async fn test_influxdb_write(store_type: StorageType) {
    common_telemetry::init_default_ut_logging();
    let (app, mut guard) =
        setup_test_http_app_with_frontend(store_type, "test_influxdb_write").await;

    let client = TestClient::new(app).await;

    // Only write field cpu.
    let result = client
        .post("/v1/influxdb/write?db=public&p=greptime&u=greptime")
        .body("test_alter,host=host1 cpu=1.2 1664370459457010101")
        .send()
        .await;
    assert_eq!(result.status(), 204);
    assert!(result.text().await.is_empty());

    // Only write field mem.
    let result = client
        .post("/v1/influxdb/write?db=public&p=greptime&u=greptime")
        .body("test_alter,host=host1 mem=10240.0 1664370469457010101")
        .send()
        .await;
    assert_eq!(result.status(), 204);
    assert!(result.text().await.is_empty());

    // Write field cpu & mem.
    let result = client
        .post("/v1/influxdb/write?db=public&p=greptime&u=greptime")
        .body("test_alter,host=host1 cpu=3.2,mem=20480.0 1664370479457010101")
        .send()
        .await;
    assert_eq!(result.status(), 204);
    assert!(result.text().await.is_empty());

    let expected = r#"[["host1",1.2,1664370459457010101,null],["host1",null,1664370469457010101,10240.0],["host1",3.2,1664370479457010101,20480.0]]"#;
    validate_data(
        "test_influxdb_write",
        &client,
        "select * from test_alter order by greptime_timestamp;",
        expected,
    )
    .await;

    guard.remove_all().await;
}

/// Flushes `table` so the rows written so far move from the memtable into SST
/// files. Replaying a query afterwards covers the encode/decode round trip and,
/// for indexed columns, the puffin files that only exist after a flush.
/// Base microsecond instant the `test_jaeger_query_api_for_trace_v1` fixture and
/// its expected responses are written against.
const JAEGER_V1_FIXTURE_BASE_MICROS: u64 = 1_738_726_754_492_421;

/// Shifts every fixture timestamp in `text` by `delta` microseconds, so expected
/// responses and query bounds follow the payload after it is moved next to now.
///
/// Only integer literals within a day of [`JAEGER_V1_FIXTURE_BASE_MICROS`] are
/// rewritten; durations, counts and ids are left alone.
fn shift_fixture_micros(text: &str, delta: i64) -> String {
    let mut out = String::with_capacity(text.len());
    let mut rest = text;
    while let Some(start) = rest.find(|c: char| c.is_ascii_digit()) {
        out.push_str(&rest[..start]);
        let digits_end = rest[start..]
            .find(|c: char| !c.is_ascii_digit())
            .map_or(rest.len(), |offset| start + offset);
        let digits = &rest[start..digits_end];
        match digits.parse::<i64>() {
            Ok(value) if (value - JAEGER_V1_FIXTURE_BASE_MICROS as i64).abs() < 86_400_000_000 => {
                out.push_str(&(value + delta).to_string())
            }
            _ => out.push_str(digits),
        }
        rest = &rest[digits_end..];
    }
    out.push_str(rest);
    out
}

async fn flush_table(client: &TestClient, table: &str) {
    // The argument is parsed as a SQL table name, so an unquoted identifier is
    // lower-cased and will not resolve a mixed-case table.
    let quoted = table
        .split('.')
        .map(|part| format!("\"{part}\""))
        .collect::<Vec<_>>()
        .join(".");
    let res = client
        .post("/v1/sql")
        .form(&[("sql", format!("ADMIN FLUSH_TABLE('{quoted}')"))])
        .send()
        .await;
    let status = res.status();
    let body = res.text().await;
    assert_eq!(status, StatusCode::OK, "flush {table} fail: {body}");
    // A failing statement still comes back as 200 with an `error` envelope.
    assert!(!body.contains("\"error\""), "flush {table} fail: {body}");
}

async fn validate_data(test_name: &str, client: &TestClient, sql: &str, expected: &str) {
    let res = client
        .get(format!("/v1/sql?sql={sql}").as_str())
        .send()
        .await;
    assert_eq!(res.status(), StatusCode::OK, "validate {test_name} fail");
    let resp = res.text().await;
    let v = get_rows_from_output(&resp);

    assert_eq!(
        expected, v,
        "validate {test_name} fail, expected: {expected}, actual: {v}"
    );
}

async fn wait_for_data(client: &TestClient, sql: &str, expected: &str) {
    wait_for_data_with_timeout(client, sql, expected, Duration::from_secs(10)).await;
}

async fn wait_for_event_data(client: &TestClient, sql: &str, expected: &str) {
    wait_for_data_with_timeout(client, sql, expected, Duration::from_secs(30)).await;
}

async fn wait_for_data_with_timeout(
    client: &TestClient,
    sql: &str,
    expected: &str,
    timeout: Duration,
) {
    tokio::time::timeout(timeout, async {
        let encoded_sql = encode(sql);
        loop {
            let res = client
                .get(format!("/v1/sql?sql={encoded_sql}").as_str())
                .send()
                .await;
            if res.status() != StatusCode::OK {
                tokio::time::sleep(Duration::from_millis(50)).await;
                continue;
            }
            let resp = res.text().await;
            let v = get_rows_from_output(&resp);

            if expected == v {
                break;
            }

            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .unwrap();
}

async fn execute_sql(client: &TestClient, sql: &str) -> TestResponse {
    let encoded_sql = encode(sql);
    client
        .get(format!("/v1/sql?sql={encoded_sql}").as_str())
        .send()
        .await
}

struct HttpWalCase {
    name: &'static str,
    get: bool,
    create_table: Option<&'static str>,
    expected_written_nodes: Option<usize>,
    path: &'static str,
    content_type: &'static str,
    body: Vec<u8>,
    headers: Vec<(&'static str, &'static str)>,
}

impl HttpWalCase {
    fn new(
        name: &'static str,
        path: &'static str,
        content_type: &'static str,
        body: impl Into<Vec<u8>>,
    ) -> Self {
        Self {
            name,
            get: false,
            create_table: None,
            expected_written_nodes: None,
            path,
            content_type,
            body: body.into(),
            headers: Vec::new(),
        }
    }
}

async fn check_http_skip_wal(name: &str, cases: &[HttpWalCase], distributed: bool) {
    common_telemetry::init_default_ut_logging();
    let mut instance = MockInstanceImpl::new(&format!("http_skip_wal_{name}"), distributed).await;
    let fe = instance.frontend();
    let server = HttpServerBuilder::new(HttpOptions::default())
        .with_sql_handler(fe.clone())
        .with_influxdb_handler(fe.clone())
        .with_opentsdb_handler(fe.clone())
        .with_log_ingest_handler(fe.clone(), None, None)
        .with_otlp_handler(fe.clone(), true)
        // The pending batcher uses BulkInsert, deliberately outside this PR.
        .with_prom_handler(
            fe.clone(),
            Some(fe),
            true,
            false,
            PromValidationMode::Strict,
            None,
        )
        .build();
    let client = TestClient::new(server.build(server.make_app()).unwrap()).await;
    for case in cases {
        if let Some(create_table) = case.create_table {
            let response = execute_sql(&client, create_table).await;
            assert!(response.status().is_success(), "{}", response.text().await);
        }
        // Warm up schema-on-write, then change only the request hint. Reusing
        // the same payload also verifies policy is not persisted on the table.
        for (round, hint) in [None, Some("true"), Some("false"), None]
            .into_iter()
            .enumerate()
        {
            common_telemetry::info!("Protocol WAL case: {}, hint: {:?}", case.name, hint);
            let before = instance.flush_and_snapshot_wal().await;
            let mut headers = vec![(
                HeaderName::from_static("content-type"),
                HeaderValue::from_static(case.content_type),
            )];
            headers.extend(case.headers.iter().map(|(key, value)| {
                (
                    HeaderName::from_static(key),
                    HeaderValue::from_static(value),
                )
            }));
            if let Some(value) = hint {
                headers.push((
                    HeaderName::from_static("x-greptime-insert-skip-wal"),
                    HeaderValue::from_static(value),
                ));
            }
            let response = if case.get {
                let mut request = client.get(case.path).body(case.body.clone());
                for (key, value) in headers {
                    request = request.header(key, value);
                }
                request.send().await
            } else {
                send_req(&client, headers, case.path, case.body.clone(), false).await
            };
            let status = response.status();
            let body = response.text().await;
            assert!(status.is_success(), "{}: {status}: {body}", case.name);
            let after = instance.flush_and_snapshot_wal().await;
            if before.keys().eq(after.keys()) {
                assert_wal_delta(&before, &after, hint == Some("true"));
                if let Some(expected_written_nodes) = case.expected_written_nodes {
                    let written_nodes = after
                        .iter()
                        .filter(|(key, (flushed_sequence, _))| *flushed_sequence > before[*key].0)
                        .map(|((node_id, _), _)| *node_id)
                        .collect::<std::collections::BTreeSet<_>>();
                    assert_eq!(
                        written_nodes.len(),
                        expected_written_nodes,
                        "{}: unexpected number of written datanodes",
                        case.name
                    );
                }
            } else {
                assert!(round == 0, "only warmup may create regions: {}", case.name);
            }
        }
    }
    instance.shutdown().await;
}

async fn send_req(
    client: &TestClient,
    headers: Vec<(HeaderName, HeaderValue)>,
    path: &str,
    body: Vec<u8>,
    with_gzip: bool,
) -> TestResponse {
    let mut req = client.post(path);

    for (k, v) in headers {
        req = req.header(k, v);
    }

    let mut len = body.len();

    if with_gzip {
        let encoded = compress_vec_with_gzip(body);
        len = encoded.len();
        req = req.header("content-encoding", "gzip").body(encoded);
    } else {
        req = req.body(body);
    }

    req.header("content-length", len).send().await
}

async fn send_log_req(
    client: &TestClient,
    table_name: &str,
    extract_keys: Option<&str>,
    req: ExportLogsServiceRequest,
    with_gzip: bool,
) -> TestResponse {
    let mut headers = vec![
        (
            HeaderName::from_static("content-type"),
            HeaderValue::from_static("application/x-protobuf"),
        ),
        (
            HeaderName::from_static(GREPTIME_LOG_TABLE_NAME_HEADER_NAME),
            HeaderValue::from_str(table_name).unwrap(),
        ),
    ];
    if let Some(extract_keys) = extract_keys {
        headers.push((
            HeaderName::from_static(GREPTIME_LOG_EXTRACT_KEYS_HEADER_NAME),
            HeaderValue::from_str(extract_keys).unwrap(),
        ));
    }

    send_req(
        client,
        headers,
        "/v1/otlp/v1/logs?db=public",
        req.encode_to_vec(),
        with_gzip,
    )
    .await
}

async fn send_trace_v1_req(
    client: &TestClient,
    table_name: &str,
    req: ExportTraceServiceRequest,
    with_gzip: bool,
) -> TestResponse {
    send_trace_v1_req_with_db(client, "public", table_name, req, with_gzip).await
}

async fn send_trace_v1_req_with_db(
    client: &TestClient,
    db_name: &str,
    table_name: &str,
    req: ExportTraceServiceRequest,
    with_gzip: bool,
) -> TestResponse {
    send_req(
        client,
        vec![
            (
                HeaderName::from_static("content-type"),
                HeaderValue::from_static("application/x-protobuf"),
            ),
            (
                HeaderName::from_static("x-greptime-pipeline-name"),
                HeaderValue::from_static(GREPTIME_INTERNAL_TRACE_PIPELINE_V1_NAME),
            ),
            (
                HeaderName::from_static("x-greptime-trace-table-name"),
                HeaderValue::from_str(table_name).unwrap(),
            ),
            (
                GREPTIME_DB_HEADER_NAME.clone(),
                HeaderValue::from_str(db_name).unwrap(),
            ),
        ],
        "/v1/otlp/v1/traces",
        req.encode_to_vec(),
        with_gzip,
    )
    .await
}

fn make_log_request(records: Vec<Value>) -> ExportLogsServiceRequest {
    serde_json::from_value(json!({
        "resourceLogs": [{
            "resource": {
                "attributes": []
            },
            "scopeLogs": [{
                "scope": {
                    "name": "",
                    "version": "",
                    "attributes": []
                },
                "logRecords": records,
                "schemaUrl": ""
            }],
            "schemaUrl": "https://opentelemetry.io/schemas/1.4.0"
        }]
    }))
    .unwrap()
}

fn make_log_record(
    trace_id: &str,
    span_id: &str,
    time_unix_nano: i64,
    body: &str,
    attributes: Vec<Value>,
) -> Value {
    json!({
        "timeUnixNano": time_unix_nano.to_string(),
        "observedTimeUnixNano": "0",
        "severityNumber": 9,
        "severityText": "Info",
        "body": {
            "stringValue": body
        },
        "attributes": attributes,
        "droppedAttributesCount": 0,
        "flags": 0,
        "traceId": trace_id,
        "spanId": span_id
    })
}

fn make_trace_v1_request(service_name: &str, spans: Vec<Value>) -> ExportTraceServiceRequest {
    serde_json::from_value(json!({
        "resourceSpans": [{
            "resource": {
                "attributes": [{
                    "key": "service.name",
                    "value": { "stringValue": service_name }
                }]
            },
            "scopeSpans": [{
                "scope": {
                    "name": "trace-v1-type-tests"
                },
                "spans": spans
            }],
            "schemaUrl": "https://opentelemetry.io/schemas/1.4.0"
        }]
    }))
    .unwrap()
}

fn make_trace_v1_span(
    trace_id: &str,
    span_id: &str,
    name: &str,
    start_time_unix_nano: i64,
    end_time_unix_nano: i64,
    attributes: Vec<Value>,
) -> Value {
    json!({
        "traceId": trace_id,
        "spanId": span_id,
        "name": name,
        "kind": 2,
        "startTimeUnixNano": start_time_unix_nano.to_string(),
        "endTimeUnixNano": end_time_unix_nano.to_string(),
        "attributes": attributes,
        "status": {
            "message": "",
            "code": 0
        }
    })
}

fn make_string_attr(key: &str, value: &str) -> Value {
    json!({
        "key": key,
        "value": {
            "stringValue": value
        }
    })
}

fn make_int_attr(key: &str, value: i64) -> Value {
    json!({
        "key": key,
        "value": {
            "intValue": value.to_string()
        }
    })
}

fn make_double_attr(key: &str, value: f64) -> Value {
    json!({
        "key": key,
        "value": {
            "doubleValue": value
        }
    })
}

fn make_bool_attr(key: &str, value: bool) -> Value {
    json!({
        "key": key,
        "value": {
            "boolValue": value
        }
    })
}

fn get_rows_from_output(output: &str) -> String {
    let resp: Value = serde_json::from_str(output).unwrap();
    resp.get("output")
        .and_then(Value::as_array)
        .and_then(|v| v.first())
        .and_then(|v| v.get("records"))
        .and_then(|v| v.get("rows"))
        .unwrap()
        .to_string()
}

fn get_output_row_count(output: &str) -> usize {
    let resp: Value = serde_json::from_str(output).unwrap();
    resp.get("output")
        .and_then(Value::as_array)
        .and_then(|v| v.first())
        .and_then(|v| v.get("records"))
        .and_then(|v| v.get("rows"))
        .and_then(Value::as_array)
        .unwrap()
        .len()
}

fn compress_vec_with_gzip(data: Vec<u8>) -> Vec<u8> {
    let mut encoder = GzEncoder::new(Vec::new(), Compression::default());
    encoder.write_all(&data).unwrap();
    encoder.finish().unwrap()
}

pub async fn test_http_memory_limit(store_type: StorageType) {
    use tests_integration::test_util::setup_test_http_app_with_frontend_and_custom_options;

    common_telemetry::init_default_ut_logging();

    let http_opts = servers::http::HttpOptions {
        addr: format!("127.0.0.1:{}", common_test_util::ports::get_port()),
        ..Default::default()
    };

    // Create memory limiter with 2KB limit and fail-fast policy.
    // Note: MemoryManager uses 1KB granularity (PermitGranularity::Kilobyte),
    // so 2KB = 2 permits. Small/medium requests should fit, large should fail.
    let memory_limiter = ServerMemoryLimiter::new(2048, OnExhaustedPolicy::Fail);

    let (app, mut guard) = setup_test_http_app_with_frontend_and_custom_options(
        store_type,
        "test_http_memory_limit",
        None,
        Some(http_opts),
        Some(memory_limiter),
    )
    .await;

    let client = TestClient::new(app).await;

    // Create table first
    let res = client
        .get("/v1/sql?sql=CREATE TABLE test_mem_limit(host STRING, cpu DOUBLE, ts TIMESTAMP TIME INDEX)")
        .send()
        .await;
    assert_eq!(res.status(), StatusCode::OK);

    // Test 1: Small POST request should succeed (uses actual memory limiting path)
    // Note: GET requests have no body, so they bypass body memory limiting entirely.
    let small_insert = "INSERT INTO test_mem_limit VALUES ('host1', 1.0, 0)";
    let res = client
        .post("/v1/sql")
        .header("Content-Type", "application/x-www-form-urlencoded")
        .body(format!("sql={}", small_insert))
        .send()
        .await;
    assert_eq!(res.status(), StatusCode::OK, "Small POST should succeed");

    // Test 1B: Medium request in the 500-1024 byte range should also succeed
    // (due to 1KB granularity alignment)
    let medium_values: Vec<String> = (0..8)
        .map(|i| format!("('host{}', {}.5, {})", i, i, i * 1000))
        .collect();
    let medium_insert = format!(
        "INSERT INTO test_mem_limit VALUES {}",
        medium_values.join(", ")
    );

    let res = client
        .post("/v1/sql")
        .header("Content-Type", "application/x-www-form-urlencoded")
        .body(format!("sql={}", medium_insert))
        .send()
        .await;
    assert_eq!(
        res.status(),
        StatusCode::OK,
        "Medium request (~700 bytes) should succeed within aligned 1KB limit"
    );

    // Test 2: Large write request should be rejected (exceeds 2KB limit)
    // Generate a large INSERT with many rows and long strings to definitely exceed 2KB
    let large_values: Vec<String> = (0..100)
        .map(|i| {
            format!(
                "('this_is_a_very_long_hostname_string_to_increase_body_size_row_{}', {}.5, {})",
                i,
                i,
                i * 1000
            )
        })
        .collect();
    let large_insert = format!(
        "INSERT INTO test_mem_limit VALUES {}",
        large_values.join(", ")
    );

    let res = client
        .post("/v1/sql")
        .header("Content-Type", "application/x-www-form-urlencoded")
        .body(format!("sql={}", large_insert))
        .send()
        .await;

    assert_eq!(
        res.status(),
        StatusCode::TOO_MANY_REQUESTS,
        "Large write should be rejected with 429"
    );

    let error_body = res.text().await;
    assert!(
        error_body.contains("Request body memory limit exceeded"),
        "Error message should be 'Request body memory limit exceeded', got: {}",
        error_body
    );

    // Test 3A: Small InfluxDB write should succeed
    let small_influx = "test_influx,host=host1 cpu=1.5 1000000000";
    let res = client
        .post("/v1/influxdb/write?db=public")
        .body(small_influx)
        .send()
        .await;
    assert_eq!(
        res.status(),
        StatusCode::NO_CONTENT,
        "Small InfluxDB write should succeed"
    );

    // Test 3B: Large InfluxDB write should be rejected
    let large_influx_body = (0..100)
        .map(|i| {
            format!(
                "test_influx,host=host{} cpu={}.5 {}",
                i,
                i,
                (i as i64) * 1000000000
            )
        })
        .collect::<Vec<_>>()
        .join("\n");

    let res = client
        .post("/v1/influxdb/write?db=public")
        .body(large_influx_body)
        .send()
        .await;

    assert_eq!(
        res.status(),
        StatusCode::TOO_MANY_REQUESTS,
        "Large InfluxDB write should be rejected"
    );

    guard.remove_all().await;
}
