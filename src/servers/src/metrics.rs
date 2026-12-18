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

#[cfg(not(windows))]
pub(crate) mod jemalloc;

use std::task::{Context, Poll};
use std::time::Instant;

use axum::extract::{MatchedPath, Request};
use axum::middleware::Next;
use axum::response::IntoResponse;
use lazy_static::lazy_static;
use prometheus::{
    Histogram, HistogramVec, IntCounter, IntCounterVec, IntGauge, register_histogram,
    register_histogram_vec, register_int_counter, register_int_counter_vec, register_int_gauge,
};
use session::context::QueryContext;
use tonic::body::Body;
use tower::{Layer, Service};

pub(crate) const METRIC_DB_LABEL: &str = "db";
pub(crate) const METRIC_CODE_LABEL: &str = "code";
pub(crate) const METRIC_TYPE_LABEL: &str = "type";
pub(crate) const METRIC_PROTOCOL_LABEL: &str = "protocol";
pub(crate) const METRIC_ERROR_COUNTER_LABEL_MYSQL: &str = "mysql";
pub(crate) const METRIC_MYSQL_SUBPROTOCOL_LABEL: &str = "subprotocol";
pub(crate) const METRIC_MYSQL_BINQUERY: &str = "binquery";
pub(crate) const METRIC_MYSQL_TEXTQUERY: &str = "textquery";
pub(crate) const METRIC_POSTGRES_SUBPROTOCOL_LABEL: &str = "subprotocol";
pub(crate) const METRIC_POSTGRES_SIMPLE_QUERY: &str = "simple";
pub(crate) const METRIC_POSTGRES_EXTENDED_QUERY: &str = "extended";
pub(crate) const METRIC_METHOD_LABEL: &str = "method";
pub(crate) const METRIC_PATH_LABEL: &str = "path";
pub(crate) const METRIC_RESULT_LABEL: &str = "result";
pub(crate) const METRIC_VERSION_LABEL: &str = "version";

pub(crate) const METRIC_SUCCESS_VALUE: &str = "success";
pub(crate) const METRIC_FAILURE_VALUE: &str = "failure";

lazy_static! {

    pub static ref HTTP_REQUEST_COUNTER: IntCounterVec = register_int_counter_vec!(
        "greptime_servers_http_request_counter",
        "servers http request counter",
        &[METRIC_METHOD_LABEL, METRIC_PATH_LABEL, METRIC_CODE_LABEL, METRIC_DB_LABEL]
    ).unwrap();

    pub static ref METRIC_ERROR_COUNTER: IntCounterVec = register_int_counter_vec!(
        "greptime_servers_error",
        "servers error",
        &[METRIC_PROTOCOL_LABEL]
    )
    .unwrap();
    /// Http SQL query duration per database.
    pub static ref METRIC_HTTP_SQL_ELAPSED: HistogramVec = register_histogram_vec!(
        "greptime_servers_http_sql_elapsed",
        "servers http sql elapsed",
        &[METRIC_DB_LABEL],
        vec![0.005, 0.01, 0.05, 0.1, 0.5, 1.0, 5.0, 10.0, 60.0, 300.0]
    )
    .unwrap();
    /// Http pql query duration per database.
    pub static ref METRIC_HTTP_PROMQL_ELAPSED: HistogramVec = register_histogram_vec!(
        "greptime_servers_http_promql_elapsed",
        "servers http promql elapsed",
        &[METRIC_DB_LABEL],
        vec![0.005, 0.01, 0.05, 0.1, 0.5, 1.0, 5.0, 10.0, 60.0, 300.0]
    )
    .unwrap();
    /// Http logs query duration per database.
    pub static ref METRIC_HTTP_LOGS_ELAPSED: HistogramVec = register_histogram_vec!(
        "greptime_servers_http_logs_elapsed",
        "servers http logs elapsed",
        &[METRIC_DB_LABEL],
        vec![0.005, 0.01, 0.05, 0.1, 0.5, 1.0, 5.0, 10.0, 60.0, 300.0]
    )
    .unwrap();
    pub static ref METRIC_AUTH_FAILURE: IntCounterVec = register_int_counter_vec!(
        "greptime_servers_auth_failure_count",
        "servers auth failure count",
        &[METRIC_CODE_LABEL]
    )
    .unwrap();
    /// Http influxdb write duration per database.
    pub static ref METRIC_HTTP_INFLUXDB_WRITE_ELAPSED: HistogramVec = register_histogram_vec!(
        "greptime_servers_http_influxdb_write_elapsed",
        "servers http influxdb write elapsed",
        &[METRIC_DB_LABEL],
        vec![0.005, 0.01, 0.05, 0.1, 0.5, 1.0, 5.0, 10.0, 60.0, 300.0]
    )
    .unwrap();
    /// Http prometheus write duration per database and remote write protocol version.
    pub static ref METRIC_HTTP_PROM_STORE_WRITE_ELAPSED: HistogramVec = register_histogram_vec!(
        "greptime_servers_http_prometheus_write_elapsed",
        "servers http prometheus write elapsed",
        &[METRIC_DB_LABEL, METRIC_VERSION_LABEL],
        vec![0.005, 0.01, 0.05, 0.1, 0.5, 1.0, 5.0, 10.0, 60.0, 300.0]
    )
    .unwrap();
    /// Prometheus remote write codec duration per protocol version.
    pub static ref METRIC_HTTP_PROM_STORE_CODEC_ELAPSED: HistogramVec = register_histogram_vec!(
        "greptime_servers_http_prometheus_codec_elapsed",
        "servers http prometheus request codec duration",
        &["type", METRIC_VERSION_LABEL],
    )
    .unwrap();
    /// The samples count of Prometheus remote write per protocol version.
    pub static ref PROM_STORE_REMOTE_WRITE_SAMPLES: IntCounterVec = register_int_counter_vec!(
        "greptime_servers_prometheus_remote_write_samples",
        "frontend prometheus remote write samples",
        &[METRIC_DB_LABEL, METRIC_VERSION_LABEL]
    )
    .unwrap();
    pub static ref PROM_STORE_REMOTE_WRITE_EXEMPLARS: IntCounterVec = register_int_counter_vec!(
        "greptime_servers_prometheus_remote_write_exemplars",
        "Acknowledged Prometheus remote write exemplars",
        &[METRIC_DB_LABEL, METRIC_VERSION_LABEL]
    ).unwrap();
    pub static ref EXEMPLARS_DROPPED_TOTAL: IntCounterVec = register_int_counter_vec!(
        "greptime_servers_exemplars_dropped_total",
        "Exemplars dropped during ingestion",
        &["protocol"]
    ).unwrap();
    /// The native histograms count of Prometheus remote write per protocol version.
    pub static ref PROM_STORE_REMOTE_WRITE_HISTOGRAMS: IntCounterVec = register_int_counter_vec!(
        "greptime_servers_prometheus_remote_write_histograms",
        "frontend prometheus remote write native histograms",
        &[METRIC_DB_LABEL, METRIC_VERSION_LABEL]
    )
    .unwrap();
    /// OTLP exponential-histogram data points rejected during conversion, by reason.
    pub static ref OTLP_EXPONENTIAL_HISTOGRAM_REJECTED_DATA_POINTS: IntCounterVec = register_int_counter_vec!(
        "greptime_servers_otlp_exponential_histogram_rejected_data_points_total",
        "Number of OTLP exponential histogram data points rejected during conversion",
        &["reason"]
    )
    .unwrap();
    pub static ref PENDING_BATCHES: IntGauge = register_int_gauge!(
        "greptime_prom_store_pending_batches",
        "Number of pending batches waiting to be flushed"
    )
    .unwrap();
    pub static ref PENDING_ROWS: IntGauge = register_int_gauge!(
        "greptime_prom_store_pending_rows",
        "Number of pending rows waiting to be flushed"
    )
    .unwrap();
    pub static ref PENDING_WORKERS: IntGauge = register_int_gauge!(
        "greptime_prom_store_pending_workers",
        "Number of active pending rows batch workers"
    )
    .unwrap();
    pub static ref FLUSH_TOTAL: IntCounter = register_int_counter!(
        "greptime_prom_store_flush_total",
        "Total number of successful batch flushes"
    )
    .unwrap();
    pub static ref FLUSH_ROWS: Histogram = register_histogram!(
        "greptime_prom_store_flush_rows",
        "Number of rows per successful flush",
        vec![100.0, 1000.0, 10000.0, 50000.0, 100000.0, 500000.0]
    )
    .unwrap();
    pub static ref FLUSH_ELAPSED: Histogram = register_histogram!(
        "greptime_prom_store_flush_elapsed",
        "Elapsed time of pending rows batch flush in seconds",
        vec![0.005, 0.01, 0.05, 0.1, 0.5, 1.0, 5.0, 10.0, 60.0, 300.0]
    )
    .unwrap();
    pub static ref FLUSH_DROPPED_ROWS: IntCounter = register_int_counter!(
        "greptime_pending_rows_flush_dropped_rows",
        "Total rows dropped due to pending rows flush failures"
    )
    .unwrap();
    pub static ref FLUSH_FAILURES: IntCounter = register_int_counter!(
        "greptime_pending_rows_flush_failures",
        "Total pending rows flush failures"
    )
    .unwrap();
    pub static ref FLOW_NOTIFICATION_DROPPED: IntCounterVec = register_int_counter_vec!(
        "greptime_prom_store_flow_notification_dropped_total",
        "Total flow notifications dropped by the pending rows batcher",
        &["reason"]
    )
    .unwrap();
    pub static ref PENDING_ROWS_BATCH_INGEST_STAGE_ELAPSED: HistogramVec = register_histogram_vec!(
        "greptime_prom_store_pending_rows_batch_ingest_stage_elapsed",
        "Elapsed time of pending rows batch ingestion stages in seconds",
        &["stage"],
        vec![0.0005, 0.001, 0.005, 0.01, 0.05, 0.1, 0.5, 1.0, 5.0, 10.0, 60.0]
    )
    .unwrap();
    pub static ref PENDING_ROWS_BATCH_FLUSH_STAGE_ELAPSED: HistogramVec = register_histogram_vec!(
        "greptime_prom_store_pending_rows_batch_flush_stage_elapsed",
        "Elapsed time of pending rows batch flush stages in seconds",
        &["stage"],
        vec![0.0005, 0.001, 0.005, 0.01, 0.05, 0.1, 0.5, 1.0, 5.0, 10.0, 60.0]
    )
    .unwrap();
    /// Http prometheus read duration per database.
    pub static ref METRIC_HTTP_PROM_STORE_READ_ELAPSED: HistogramVec = register_histogram_vec!(
        "greptime_servers_http_prometheus_read_elapsed",
        "servers http prometheus read elapsed",
        &[METRIC_DB_LABEL]
    )
    .unwrap();
    /// Http prometheus endpoint query duration per database.
    pub static ref METRIC_HTTP_PROMETHEUS_PROMQL_ELAPSED: HistogramVec = register_histogram_vec!(
        "greptime_servers_http_prometheus_promql_elapsed",
        "servers http prometheus promql elapsed",
        &[METRIC_DB_LABEL, METRIC_METHOD_LABEL]
    )
    .unwrap();
    pub static ref METRIC_HTTP_OPENTELEMETRY_METRICS_ELAPSED: HistogramVec =
        register_histogram_vec!(
            "greptime_servers_http_otlp_metrics_elapsed",
            "servers_http_otlp_metrics_elapsed",
            &[METRIC_DB_LABEL]
        )
        .unwrap();
    pub static ref METRIC_HTTP_OPENTELEMETRY_TRACES_ELAPSED: HistogramVec =
        register_histogram_vec!(
            "greptime_servers_http_otlp_traces_elapsed",
            "servers http otlp traces elapsed",
            &[METRIC_DB_LABEL]
        )
        .unwrap();
    pub static ref METRIC_HTTP_OPENTELEMETRY_LOGS_ELAPSED: HistogramVec =
    register_histogram_vec!(
        "greptime_servers_http_otlp_logs_elapsed",
        "servers http otlp logs elapsed",
        &[METRIC_DB_LABEL]
    )
    .unwrap();
    pub static ref METRIC_HTTP_LOGS_INGESTION_COUNTER: IntCounterVec = register_int_counter_vec!(
        "greptime_servers_http_logs_ingestion_counter",
        "servers http logs ingestion counter",
        &[METRIC_DB_LABEL]
    )
    .unwrap();
    pub static ref METRIC_HTTP_LOGS_INGESTION_ELAPSED: HistogramVec =
        register_histogram_vec!(
            "greptime_servers_http_logs_ingestion_elapsed",
            "servers http logs ingestion elapsed",
            &[METRIC_DB_LABEL, METRIC_RESULT_LABEL]
        )
        .unwrap();
    pub static ref METRIC_HTTP_LOGS_UTF8_RETRIES_TOTAL: IntCounterVec = register_int_counter_vec!(
        "greptime_servers_http_logs_utf8_retries_total",
        "UTF-8 parse retry attempts for HTTP logs and pipeline dry-runs, per JSON/JSON stream payload or NDJSON line, regardless of outcome",
        &["format"]
    )
    .unwrap();

    /// Count of logs ingested into Loki.
    pub static ref METRIC_LOKI_LOGS_INGESTION_COUNTER: IntCounterVec = register_int_counter_vec!(
        "greptime_servers_loki_logs_ingestion_counter",
        "servers loki logs ingestion counter",
        &[METRIC_DB_LABEL]
    )
    .unwrap();
    pub static ref METRIC_LOKI_LOGS_INGESTION_ELAPSED: HistogramVec =
        register_histogram_vec!(
            "greptime_servers_loki_logs_ingestion_elapsed",
            "servers loki logs ingestion elapsed",
            &[METRIC_DB_LABEL, METRIC_RESULT_LABEL]
        )
        .unwrap();
    pub static ref METRIC_ELASTICSEARCH_LOGS_INGESTION_ELAPSED: HistogramVec =
        register_histogram_vec!(
            "greptime_servers_elasticsearch_logs_ingestion_elapsed",
            "servers elasticsearch logs ingestion elapsed",
            &[METRIC_DB_LABEL]
        )
        .unwrap();

    /// Count of documents ingested into Elasticsearch logs.
    pub static ref METRIC_ELASTICSEARCH_LOGS_DOCS_COUNT: IntCounterVec = register_int_counter_vec!(
        "greptime_servers_elasticsearch_logs_docs_count",
        "servers elasticsearch ingest logs docs count",
        &[METRIC_DB_LABEL]
    )
    .unwrap();

    pub static ref METRIC_HTTP_LOGS_TRANSFORM_ELAPSED: HistogramVec =
        register_histogram_vec!(
            "greptime_servers_http_logs_transform_elapsed",
            "servers http logs transform elapsed",
            &[METRIC_DB_LABEL, METRIC_RESULT_LABEL]
        )
        .unwrap();
    pub static ref METRIC_MYSQL_CONNECTIONS: IntGauge = register_int_gauge!(
        "greptime_servers_mysql_connection_count",
        "servers mysql connection count"
    )
    .unwrap();
    pub static ref METRIC_MYSQL_QUERY_TIMER: HistogramVec = register_histogram_vec!(
        "greptime_servers_mysql_query_elapsed",
        "servers mysql query elapsed",
        &[METRIC_MYSQL_SUBPROTOCOL_LABEL, METRIC_DB_LABEL],
        vec![0.005, 0.01, 0.05, 0.1, 0.5, 1.0, 5.0, 10.0, 60.0, 300.0]
    )
    .unwrap();
    pub static ref METRIC_MYSQL_PREPARED_COUNT: IntCounterVec = register_int_counter_vec!(
        "greptime_servers_mysql_prepared_count",
        "servers mysql prepared count",
        &[METRIC_DB_LABEL]
    )
    .unwrap();
    pub static ref METRIC_POSTGRES_CONNECTIONS: IntGauge = register_int_gauge!(
        "greptime_servers_postgres_connection_count",
        "servers postgres connection count"
    )
    .unwrap();
    pub static ref METRIC_POSTGRES_QUERY_TIMER: HistogramVec = register_histogram_vec!(
        "greptime_servers_postgres_query_elapsed",
        "servers postgres query elapsed",
        &[METRIC_POSTGRES_SUBPROTOCOL_LABEL, METRIC_DB_LABEL],
        vec![0.005, 0.01, 0.05, 0.1, 0.5, 1.0, 5.0, 10.0, 60.0, 300.0]
    )
    .unwrap();
    pub static ref METRIC_POSTGRES_PREPARED_COUNT: IntCounter = register_int_counter!(
        "greptime_servers_postgres_prepared_count",
        "servers postgres prepared count"
    )
    .unwrap();
    pub static ref METRIC_POSTGRES_COPY_IN_ROWS: IntCounter = register_int_counter!(
        "greptime_servers_postgres_copy_in_rows",
        "servers postgres COPY FROM STDIN rows written"
    )
    .unwrap();
    pub static ref METRIC_SERVER_GRPC_DB_REQUEST_TIMER: HistogramVec = register_histogram_vec!(
        "greptime_servers_grpc_db_request_elapsed",
        "servers grpc db request elapsed",
        &[METRIC_DB_LABEL, METRIC_TYPE_LABEL, METRIC_CODE_LABEL]
    )
    .unwrap();
    pub static ref METRIC_SERVER_GRPC_PROM_REQUEST_TIMER: HistogramVec = register_histogram_vec!(
        "greptime_servers_grpc_prom_request_elapsed",
        "servers grpc prom request elapsed",
        &[METRIC_DB_LABEL],
        vec![0.005, 0.01, 0.05, 0.1, 0.5, 1.0, 5.0, 10.0, 60.0, 300.0]
    )
    .unwrap();
    pub static ref METRIC_HTTP_REQUESTS_TOTAL: IntCounterVec = register_int_counter_vec!(
        "greptime_servers_http_requests_total",
        "servers http requests total",
        &[METRIC_METHOD_LABEL, METRIC_PATH_LABEL, METRIC_CODE_LABEL, METRIC_DB_LABEL]
    )
    .unwrap();
    pub static ref METRIC_HTTP_REQUESTS_ELAPSED: HistogramVec = register_histogram_vec!(
        "greptime_servers_http_requests_elapsed",
        "servers http requests elapsed",
        &[METRIC_METHOD_LABEL, METRIC_PATH_LABEL, METRIC_CODE_LABEL, METRIC_DB_LABEL],
        vec![0.005, 0.01, 0.05, 0.1, 0.5, 1.0, 5.0, 10.0, 60.0, 300.0]
    )
    .unwrap();
    pub static ref METRIC_GRPC_REQUESTS_TOTAL: IntCounterVec = register_int_counter_vec!(
        "greptime_servers_grpc_requests_total",
        "servers grpc requests total",
        &[METRIC_PATH_LABEL, METRIC_CODE_LABEL]
    )
    .unwrap();
    pub static ref METRIC_GRPC_REQUESTS_ELAPSED: HistogramVec = register_histogram_vec!(
        "greptime_servers_grpc_requests_elapsed",
        "servers grpc requests elapsed",
        &[METRIC_PATH_LABEL, METRIC_CODE_LABEL],
        vec![0.005, 0.01, 0.05, 0.1, 0.5, 1.0, 5.0, 10.0, 60.0, 300.0]
    )
    .unwrap();
    pub static ref METRIC_JAEGER_QUERY_ELAPSED: HistogramVec = register_histogram_vec!(
        "greptime_servers_jaeger_query_elapsed",
        "servers jaeger query elapsed",
        &[METRIC_DB_LABEL, METRIC_PATH_LABEL]
    ).unwrap();

    pub static ref GRPC_BULK_INSERT_ELAPSED: Histogram = register_histogram!(
        "greptime_servers_bulk_insert_elapsed",
        "servers handle bulk insert elapsed",
    ).unwrap();

    // Unified request memory metrics
    /// Current memory in use by all concurrent requests (HTTP, gRPC, Flight).
    pub static ref REQUEST_MEMORY_IN_USE: IntGauge = register_int_gauge!(
        "greptime_servers_request_memory_in_use_bytes",
        "bytes currently reserved for all concurrent request bodies and messages"
    ).unwrap();

    /// Maximum configured memory for all concurrent requests.
    pub static ref REQUEST_MEMORY_LIMIT: IntGauge = register_int_gauge!(
        "greptime_servers_request_memory_limit_bytes",
        "maximum bytes allowed for all concurrent request bodies and messages"
    ).unwrap();

    /// Total number of requests rejected due to memory exhaustion.
    pub static ref REQUEST_MEMORY_REJECTED: IntCounterVec = register_int_counter_vec!(
        "greptime_servers_request_memory_rejected_total",
        "number of requests rejected due to memory limit",
        &["reason"]
    ).unwrap();
}

// Based on https://github.com/hyperium/tonic/blob/master/examples/src/tower/server.rs
// See https://github.com/hyperium/tonic/issues/242
/// A metrics middleware.
#[derive(Debug, Clone, Default)]
pub(crate) struct MetricsMiddlewareLayer;

impl<S> Layer<S> for MetricsMiddlewareLayer {
    type Service = MetricsMiddleware<S>;

    fn layer(&self, service: S) -> Self::Service {
        MetricsMiddleware { inner: service }
    }
}

#[derive(Debug, Clone)]
pub(crate) struct MetricsMiddleware<S> {
    inner: S,
}

impl<S> Service<http::Request<Body>> for MetricsMiddleware<S>
where
    S: Service<http::Request<Body>, Response = http::Response<Body>> + Clone + Send + 'static,
    S::Future: Send + 'static,
{
    type Response = S::Response;
    type Error = S::Error;
    type Future = futures::future::BoxFuture<'static, Result<Self::Response, Self::Error>>;

    fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        self.inner.poll_ready(cx)
    }

    fn call(&mut self, req: http::Request<Body>) -> Self::Future {
        // This is necessary because tonic internally uses `tower::buffer::Buffer`.
        // See https://github.com/tower-rs/tower/issues/547#issuecomment-767629149
        // for details on why this is necessary
        let clone = self.inner.clone();
        let mut inner = std::mem::replace(&mut self.inner, clone);

        Box::pin(async move {
            let start = Instant::now();
            let path = req.uri().path().to_string();

            // Do extra async work here...
            let response = inner.call(req).await?;

            let latency = start.elapsed().as_secs_f64();
            let status = response.status().as_u16().to_string();

            let labels = [path.as_str(), status.as_str()];
            METRIC_GRPC_REQUESTS_TOTAL.with_label_values(&labels).inc();
            METRIC_GRPC_REQUESTS_ELAPSED
                .with_label_values(&labels)
                .observe(latency);

            Ok(response)
        })
    }
}

/// A middleware to record metrics for HTTP.
// Based on https://github.com/tokio-rs/axum/blob/axum-v0.6.16/examples/prometheus-metrics/src/main.rs
pub(crate) async fn http_metrics_layer(req: Request, next: Next) -> impl IntoResponse {
    let start = Instant::now();
    let path = if let Some(matched_path) = req.extensions().get::<MatchedPath>() {
        matched_path.as_str().to_string()
    } else {
        req.uri().path().to_string()
    };
    let method = req.method().clone();

    let query_ctx = req.extensions().get::<QueryContext>().cloned();
    let response = next.run(req).await;

    // Schema admission and form selection run inside this layer.
    let db = query_ctx
        .as_ref()
        .and_then(QueryContext::metrics_db)
        .unwrap_or_else(|| "unknown".to_string());
    let latency = start.elapsed().as_secs_f64();
    let status = response.status();
    let status = status.as_str();
    let method_str = method.as_str();

    let labels = [method_str, &path, status, db.as_str()];
    METRIC_HTTP_REQUESTS_TOTAL.with_label_values(&labels).inc();
    METRIC_HTTP_REQUESTS_ELAPSED
        .with_label_values(&labels)
        .observe(latency);

    response
}

#[tokio::test]
async fn test_http_metrics_deferred_schema_selection() {
    use axum::body::Body;
    use axum::routing::get;
    use axum::{Extension, Router, middleware};
    use tower::ServiceExt;

    use crate::http::authorize::{AuthState, bind_schema_scope, check_http_auth};

    let bound = "/v1/test_metrics_deferred_bind_schema";
    let selected = "/v1/test_metrics_deferred_handler_schema";
    let app = Router::new()
        .route(
            bound,
            get(|| async {}).route_layer(middleware::from_fn(bind_schema_scope)),
        )
        .route(
            selected,
            get(|Extension(mut ctx): Extension<QueryContext>| async move {
                crate::http::authorize::select_database(&mut ctx, Some("analytics"), None)
                    .await
                    .unwrap();
            }),
        )
        .layer(middleware::from_fn(http_metrics_layer))
        .layer(middleware::from_fn_with_state(
            AuthState::new(None),
            check_http_auth,
        ));

    for (path, db) in [(bound, "public"), (selected, "analytics")] {
        let count = |db: &str| {
            let labels = ["GET", path, "200", db];
            (
                METRIC_HTTP_REQUESTS_TOTAL.with_label_values(&labels).get(),
                METRIC_HTTP_REQUESTS_ELAPSED
                    .with_label_values(&labels)
                    .get_sample_count(),
            )
        };
        let (total, elapsed) = count(db);
        let empty = count("");
        let req = Request::builder().uri(path).body(Body::empty()).unwrap();
        let response = app.clone().oneshot(req).await.unwrap();
        assert_eq!(response.status(), axum::http::StatusCode::OK);
        assert_eq!(count(db), (total + 1, elapsed + 1));
        assert_eq!(count(""), empty);
    }
}

/// Re-executes the calling test in an isolated child process when running under a
/// multi-test runner (such as `cargo test` or direct test-binary execution) so
/// assertions on process-global Prometheus counters cannot race with sibling tests.
/// Returns `true` in the parent wrapper after verifying the isolated child passed.
#[cfg(any(test, feature = "testing"))]
pub fn isolate_process_global_counter_test(module_path: &str, test_name: &str) -> bool {
    const ISOLATED_ENV: &str = "GREPTIME_TEST_ISOLATED_COUNTER";
    if std::env::var_os("NEXTEST_EXECUTION_MODE").as_deref()
        == Some(std::ffi::OsStr::new("process-per-test"))
    {
        return false;
    }
    let relative_module = module_path
        .split_once("::")
        .map(|(_, rest)| rest)
        .unwrap_or("");
    let exact = if relative_module.is_empty() {
        test_name.to_string()
    } else {
        format!("{relative_module}::{test_name}")
    };
    if std::env::var(ISOLATED_ENV).as_deref() == Ok(exact.as_str()) {
        return false;
    }
    let output = std::process::Command::new(std::env::current_exe().unwrap())
        .args(["--exact", &exact, "--test-threads=1"])
        .env(ISOLATED_ENV, &exact)
        .output()
        .unwrap();
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(
        output.status.success() && stdout.contains("1 passed"),
        "isolated counter test `{exact}` failed\nstdout:\n{stdout}\nstderr:\n{}",
        String::from_utf8_lossy(&output.stderr)
    );
    true
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::time::SystemTime;

    use api::v1::RowInsertRequests;
    use async_trait::async_trait;
    use auth::tests::MockUserProvider;
    use axum::Router;
    use axum::body::Body;
    use axum::http::Request;
    use axum::http::request::Builder;
    use axum::routing::get;
    use common_query::Output;
    use common_recordbatch::RecordBatches;
    use datatypes::timestamp::TimestampNanosecond;
    use pipeline::{Pipeline, PipelineInfo, PipelineOptions, PipelineVersion};
    use prometheus::core::Collector;
    use promql_parser::label::Matcher;
    use query::parser::PromQuery;
    use session::context::QueryContextRef;
    use tower::ServiceExt;

    use super::*;
    use crate::error::Result;
    use crate::http::handler::tests::TestSqlQueryHandler;
    use crate::http::{HttpOptions, HttpServerBuilder};
    use crate::influxdb::InfluxdbRequest;
    use crate::prometheus_handler::PrometheusHandler;
    use crate::query_handler::{InfluxdbLineProtocolHandler, PipelineHandler};

    #[tokio::test]
    async fn test_http_metrics_admitted_db() {
        if isolate_process_global_counter_test(module_path!(), "test_http_metrics_admitted_db") {
            return;
        }

        for with_auth in [true, false] {
            let handler = Arc::new(TestHandler);
            let mut server = HttpServerBuilder::new(HttpOptions::default())
                .with_prometheus_handler(handler.clone())
                .with_sql_handler(Arc::new(TestSqlQueryHandler::default()))
                .with_influxdb_handler(handler.clone())
                .with_log_ingest_handler(handler, None, None)
                .with_admin_checker(auth::DefaultPermissionChecker::arc())
                .with_extra_router(
                    Router::new()
                        .route("/v1/bound", get(|| async {}))
                        .route("/admin/plugin", get(|| async {})),
                )
                .with_catalog_scoped_router(Router::new().route("/v1/catalog", get(|| async {})));
            if with_auth {
                server = server.with_user_provider(Arc::new(MockUserProvider {
                    schema: "analytics".to_string(),
                    ..Default::default()
                }));
            }
            let server = server.build();
            let app = server.build(server.make_app()).unwrap();

            let check = async |request: Builder, body: &'static str, status: u16, db: &str| {
                let req = request.body(Body::from(body)).unwrap();
                let method = req.method().clone();
                let uri = req.uri().clone();
                // Check for extra series without creating them by looking up rejected labels.
                METRIC_HTTP_REQUESTS_TOTAL.reset();
                METRIC_HTTP_REQUESTS_ELAPSED.reset();
                let actual = app.clone().oneshot(req).await.unwrap().status();
                assert_eq!(actual, status, "{method} {uri}");
                let labels = [method.as_str(), uri.path(), actual.as_str(), db];
                let total = METRIC_HTTP_REQUESTS_TOTAL.with_label_values(&labels).get();
                let elapsed = METRIC_HTTP_REQUESTS_ELAPSED
                    .with_label_values(&labels)
                    .get_sample_count();
                assert_eq!((total, elapsed), (1, 1), "{method} {uri} db={db}");
                for family in METRIC_HTTP_REQUESTS_TOTAL
                    .collect()
                    .into_iter()
                    .chain(METRIC_HTTP_REQUESTS_ELAPSED.collect())
                {
                    assert_eq!(family.get_metric().len(), 1, "{uri}: {family:?}");
                }
            };
            let auth = |req: Builder| {
                if with_auth {
                    req.header("authorization", "Basic Z3JlcHRpbWU6Z3JlcHRpbWU=")
                } else {
                    req
                }
            };
            let post = |uri: &str| {
                auth(Request::post(uri)).header("content-type", "application/x-www-form-urlencoded")
            };

            // Stage 1 rejects malformed URL selectors before the metrics layer runs.
            METRIC_HTTP_REQUESTS_TOTAL.reset();
            METRIC_HTTP_REQUESTS_ELAPSED.reset();
            let req = post("/v1/sql?db=greptime-")
                .body(Body::from("sql=SELECT+1"))
                .unwrap();
            assert_eq!(app.clone().oneshot(req).await.unwrap().status(), 400);
            for family in METRIC_HTTP_REQUESTS_TOTAL
                .collect()
                .into_iter()
                .chain(METRIC_HTTP_REQUESTS_ELAPSED.collect())
            {
                assert!(family.get_metric().is_empty(), "{family:?}");
            }

            for uri in [
                "/v1/prometheus/api/v1/status/buildinfo?db=archive_buildinfo",
                "/v1/prometheus/api/v1/format_query?db=archive_format&query=up",
                "/v1/prometheus/api/v1/parse_query?db=archive_parse&query=up",
                "/v1/catalog?db=archive_catalog",
                "/v1/sql/parse?db=archive_sql_parse&sql=SELECT%201",
                "/v1/sql/format?db=archive_sql_format&sql=SELECT%201",
                "/v1/capabilities?db=archive_capabilities",
                "/admin/plugin?db=archive_admin",
            ] {
                check(auth(Request::get(uri)), "", 200, "unknown").await;
            }
            for uri in [
                "/v1/health?db=archive_health",
                "/v1/influxdb/health?db=archive_influx_health",
                "/v1/splunk/services/collector/health?db=archive_splunk_health",
                "/v1/splunk/services/collector/health/1.0?db=archive_splunk_versioned",
            ] {
                check(Request::get(uri), "", 200, "unknown").await;
            }
            let query = "/v1/prometheus/api/v1/query";
            let sql = "/v1/sql?db=analytics";
            let bound = |db: &str| auth(Request::get(format!("/v1/bound?db={db}")));
            let bucket = |db: &str| {
                auth(Request::post(format!(
                    "/v1/influxdb/api/v2/write?bucket={db}"
                )))
            };
            if with_auth {
                for request in [
                    post("/v1/prometheus/api/v1/query?db=archive_query_denied"),
                    post(query).header("x-greptime-db-name", "archive_header_denied"),
                    bound("archive_bound_denied"),
                    bucket("archive_bucket_denied"),
                    post("/v1/sql?db=archive_sql_denied"),
                    auth(Request::post(
                        "/v1/splunk/services/collector/event?db=archive_splunk_denied",
                    )),
                ] {
                    check(request, "", 403, "unknown").await;
                }
            } else {
                check(
                    post(query),
                    "query=up&db=custom-analytics",
                    200,
                    "custom-analytics",
                )
                .await;
            }
            let default_db = if with_auth { "unknown" } else { "public" };
            for (request, body, status, db) in [
                (
                    Request::get("/v1/influxdb/ping?db=archive_ping"),
                    "",
                    204,
                    "unknown",
                ),
                (bound("analytics"), "", 200, "analytics"),
                (bucket("analytics"), "cpu value=1 42", 204, "analytics"),
                (
                    post("/v1/prometheus/api/v1/query?db=analytics"),
                    "query=up",
                    200,
                    "analytics",
                ),
                (post(query), "query=up&db=analytics", 200, "analytics"),
                (post(sql), "sql=SELECT+1", 200, "analytics"),
                (post("/v1/sql"), "sql=SELECT+1", 200, default_db),
                (post(query), "query=up&db=greptime-", 400, "unknown"),
                (
                    auth(Request::post("/v1/sql?db=archive_early")),
                    "",
                    415,
                    "unknown",
                ),
                // A handler error after admission still belongs to the selected database.
                (post(sql), "", 400, "analytics"),
            ] {
                check(request, body, status, db).await;
            }
        }
    }

    struct TestHandler;

    #[async_trait]
    impl PrometheusHandler for TestHandler {
        async fn do_query(&self, _: &PromQuery, _: QueryContextRef) -> Result<Output> {
            Ok(Output::new_with_record_batches(RecordBatches::empty()))
        }

        async fn check_query_permission(&self, _: &[PromQuery], _: &QueryContextRef) -> Result<()> {
            unreachable!()
        }

        async fn check_query_target_permission(
            &self,
            _: auth::PermissionTableTargets,
            _: &QueryContextRef,
        ) -> Result<()> {
            unreachable!()
        }

        async fn filter_metadata_metric_names(
            &self,
            _: Vec<String>,
            _: &str,
            _: &QueryContextRef,
        ) -> Result<Vec<String>> {
            unreachable!()
        }

        async fn filter_metadata_schema_names(
            &self,
            _: Vec<String>,
            _: &QueryContextRef,
        ) -> Result<Vec<String>> {
            unreachable!()
        }

        async fn query_metric_names(
            &self,
            _: Vec<Matcher>,
            _: &str,
            _: &QueryContextRef,
        ) -> Result<Vec<String>> {
            unreachable!()
        }

        async fn legacy_discovery_metric_names(
            &self,
            _: Vec<auth::PermissionTableTarget>,
            _: Vec<Matcher>,
            _: &str,
            _: &QueryContextRef,
        ) -> Result<Vec<String>> {
            crate::error::NotSupportedSnafu {
                feat: "legacy discovery metric names",
            }
            .fail()
        }

        async fn query_metric_names_by_labels(
            &self,
            _: Vec<Matcher>,
            _: &str,
            _: SystemTime,
            _: SystemTime,
            _: &QueryContextRef,
        ) -> Result<Vec<String>> {
            unreachable!()
        }

        async fn query_label_values(
            &self,
            _: String,
            _: String,
            _: Vec<Matcher>,
            _: SystemTime,
            _: SystemTime,
            _: &QueryContextRef,
        ) -> Result<Vec<String>> {
            unreachable!()
        }

        fn catalog_manager(&self) -> catalog::CatalogManagerRef {
            unreachable!()
        }
    }

    #[async_trait]
    impl InfluxdbLineProtocolHandler for TestHandler {
        async fn exec(&self, _: InfluxdbRequest, _: QueryContextRef) -> Result<Output> {
            Ok(Output::new_with_affected_rows(1))
        }
    }

    #[async_trait]
    impl PipelineHandler for TestHandler {
        async fn insert(&self, _: RowInsertRequests, _: QueryContextRef) -> Result<Output> {
            unreachable!()
        }

        async fn insert_all(
            &self,
            _: Vec<(QueryContextRef, RowInsertRequests)>,
        ) -> Result<Vec<Result<Output>>> {
            unreachable!()
        }

        fn check_pipeline_query_permission(
            &self,
            _: &QueryContextRef,
            _: Option<&str>,
        ) -> Result<()> {
            unreachable!()
        }

        async fn get_pipeline(
            &self,
            _: &str,
            _: PipelineVersion,
            _: QueryContextRef,
        ) -> Result<Arc<Pipeline>> {
            unreachable!()
        }

        async fn insert_pipeline(
            &self,
            _: &str,
            _: &str,
            _: &str,
            _: QueryContextRef,
        ) -> Result<PipelineInfo> {
            unreachable!()
        }

        async fn delete_pipeline(
            &self,
            _: &str,
            _: PipelineVersion,
            _: QueryContextRef,
        ) -> Result<Option<()>> {
            unreachable!()
        }

        async fn get_table(
            &self,
            _: &str,
            _: &QueryContext,
        ) -> catalog::error::Result<Option<table::TableRef>> {
            unreachable!()
        }

        fn pipeline_options(&self) -> &PipelineOptions {
            unreachable!()
        }

        fn build_pipeline(&self, _: &str) -> Result<Pipeline> {
            unreachable!()
        }

        async fn get_pipeline_str(
            &self,
            _: &str,
            _: PipelineVersion,
            _: QueryContextRef,
        ) -> Result<(String, TimestampNanosecond)> {
            unreachable!()
        }
    }
}
