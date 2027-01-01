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

use api::v1::RowInsertRequests;
use async_trait::async_trait;
use axum::body::{Body, to_bytes};
use axum::{Router, middleware};
use common_query::Output;
use servers_api::error::Result;
use session::context::QueryContextRef;
use tower::ServiceExt;

use super::*;

#[tokio::test]
async fn metric_failure_is_a_protobuf_invalid_argument() {
    let response = OtlpMetricsResponse::Failure(MetricsIngestOutcome {
        error_message: Some("reserved temporality label".to_string()),
        ..Default::default()
    })
    .into_response();

    assert_eq!(StatusCode::BAD_REQUEST, response.status());
    assert_eq!(
        &CONTENT_TYPE_PROTOBUF,
        response.headers().get(header::CONTENT_TYPE).unwrap()
    );
    let body = to_bytes(response.into_body(), 1024).await.unwrap();
    let status = GoogleRpcStatus::decode(body).unwrap();
    assert_eq!(tonic::Code::InvalidArgument as i32, status.code);
    assert_eq!("reserved temporality label", status.message);
}

#[tokio::test]
async fn trace_failure_is_a_protobuf_invalid_argument() {
    let response = OtlpTraceResponse::Failure(TraceIngestOutcome {
        rejected_spans: 2,
        error_message: Some("Accepted 0 spans, rejected 2 spans".to_string()),
        ..Default::default()
    })
    .into_response();

    assert_eq!(StatusCode::BAD_REQUEST, response.status());
    assert_eq!(
        &CONTENT_TYPE_PROTOBUF,
        response.headers().get(header::CONTENT_TYPE).unwrap()
    );
    let body = to_bytes(response.into_body(), 1024).await.unwrap();
    let status = GoogleRpcStatus::decode(body).unwrap();
    assert_eq!(tonic::Code::InvalidArgument as i32, status.code);
    assert_eq!("Accepted 0 spans, rejected 2 spans", status.message);
}

struct UnreachableHandler;

#[async_trait]
impl crate::query_handler::PipelineHandler for UnreachableHandler {
    async fn insert(&self, _input: RowInsertRequests, _ctx: QueryContextRef) -> Result<Output> {
        unreachable!()
    }

    async fn insert_all(
        &self,
        _inputs: Vec<(QueryContextRef, RowInsertRequests)>,
    ) -> Result<Vec<Result<Output>>> {
        unreachable!()
    }

    fn check_pipeline_query_permission(
        &self,
        _query_ctx: &QueryContextRef,
        _name: Option<&str>,
    ) -> Result<()> {
        unreachable!()
    }

    async fn get_pipeline(
        &self,
        _name: &str,
        _version: pipeline::PipelineVersion,
        _query_ctx: QueryContextRef,
    ) -> Result<Arc<pipeline::Pipeline>> {
        unreachable!()
    }

    async fn insert_pipeline(
        &self,
        _name: &str,
        _content_type: &str,
        _pipeline: &str,
        _query_ctx: QueryContextRef,
    ) -> Result<pipeline::PipelineInfo> {
        unreachable!()
    }

    async fn delete_pipeline(
        &self,
        _name: &str,
        _version: pipeline::PipelineVersion,
        _query_ctx: QueryContextRef,
    ) -> Result<Option<()>> {
        unreachable!()
    }

    async fn get_table(
        &self,
        _table: &str,
        _query_ctx: &session::context::QueryContext,
    ) -> std::result::Result<Option<Arc<table::Table>>, catalog::error::Error> {
        unreachable!()
    }

    fn pipeline_options(&self) -> &pipeline::PipelineOptions {
        unreachable!()
    }

    fn build_pipeline(&self, _pipeline: &str) -> Result<pipeline::Pipeline> {
        unreachable!()
    }

    async fn get_pipeline_str(
        &self,
        _name: &str,
        _version: pipeline::PipelineVersion,
        _query_ctx: QueryContextRef,
    ) -> Result<(String, datatypes::timestamp::TimestampNanosecond)> {
        unreachable!()
    }

    async fn put_elasticsearch_metadata(
        &self,
        _: crate::query_handler::ElasticsearchMetadataKind,
        _: &str,
        _: &str,
        _: &str,
        _: QueryContextRef,
    ) -> Result<()> {
        unreachable!()
    }

    async fn list_elasticsearch_metadata(
        &self,
        _: crate::query_handler::ElasticsearchMetadataKind,
        _: &str,
        _: Option<&str>,
        _: QueryContextRef,
    ) -> Result<Vec<(String, String)>> {
        unreachable!()
    }

    async fn delete_elasticsearch_metadata(
        &self,
        _: crate::query_handler::ElasticsearchMetadataKind,
        _: &str,
        _: &str,
        _: QueryContextRef,
    ) -> Result<bool> {
        unreachable!()
    }
}

#[async_trait]
impl crate::query_handler::OpenTelemetryProtocolHandler for UnreachableHandler {
    async fn metrics(
        &self,
        _request: ExportMetricsServiceRequest,
        _ctx: QueryContextRef,
        _memory_limiter: Option<(crate::request_memory_limiter::ServerMemoryLimiter, u64)>,
    ) -> Result<crate::query_handler::MetricsIngestOutcome> {
        unreachable!()
    }

    async fn traces(
        &self,
        _pipeline_handler: crate::query_handler::PipelineHandlerRef,
        _request: ExportTraceServiceRequest,
        _pipeline: pipeline::PipelineWay,
        _pipeline_params: pipeline::GreptimePipelineParams,
        _table_name: String,
        _ctx: QueryContextRef,
    ) -> Result<crate::query_handler::TraceIngestOutcome> {
        unreachable!()
    }

    async fn logs(
        &self,
        _pipeline_handler: crate::query_handler::PipelineHandlerRef,
        _request: ExportLogsServiceRequest,
        _pipeline: pipeline::PipelineWay,
        _pipeline_params: pipeline::GreptimePipelineParams,
        _table_name: String,
        _ctx: QueryContextRef,
    ) -> Result<Vec<Output>> {
        unreachable!()
    }
}

async fn decode_status(response: Response, expected: StatusCode, code: tonic::Code) -> String {
    assert_eq!(expected, response.status());
    assert_eq!(
        CONTENT_TYPE_PROTOBUF,
        response.headers()[header::CONTENT_TYPE]
    );
    let (parts, body) = response.into_parts();
    let body = to_bytes(body, 64 * 1024).await.unwrap();
    if let Some(length) = parts.headers.get(header::CONTENT_LENGTH) {
        assert_eq!(*length, body.len().to_string());
    }
    let status = GoogleRpcStatus::decode(body).unwrap();
    assert_eq!(code as i32, status.code);
    status.message
}

#[tokio::test]
async fn otlp_handler_error_statuses() {
    use common_error::ext::BoxedError;
    use common_error::mock::MockError;
    use common_error::status_code::StatusCode as DbStatus;
    use tonic::Code;

    let decode_error = ExportMetricsServiceRequest::decode(&[0xff][..])
        .context(error::DecodeOtlpRequestSnafu {
            content_type: CONTENT_TYPE_PROTOBUF_STR,
        })
        .unwrap_err();
    let table_changed = error::LogicalTableChangedSnafu {
        reason: "schema version changed",
    }
    .build();
    assert_eq!("retryable", table_changed.retry_hint().as_str());
    for (err, status, code) in [
        (
            table_changed,
            StatusCode::SERVICE_UNAVAILABLE,
            Code::Unavailable,
        ),
        (
            error::UnsupportedJsonContentTypeSnafu {}.build(),
            StatusCode::BAD_REQUEST,
            Code::InvalidArgument,
        ),
        (decode_error, StatusCode::BAD_REQUEST, Code::InvalidArgument),
        (
            error::UnreadPutResponsesSnafu { pending: 1usize }.build(),
            StatusCode::TOO_MANY_REQUESTS,
            Code::ResourceExhausted,
        ),
        (
            error::SuspendedSnafu {}.build(),
            StatusCode::SERVICE_UNAVAILABLE,
            Code::Unavailable,
        ),
        (
            error::Error::Other {
                source: BoxedError::new(MockError::new(DbStatus::RegionNotFound)),
                location: snafu::Location::default(),
            },
            StatusCode::SERVICE_UNAVAILABLE,
            Code::Unavailable,
        ),
        (
            error::Error::Other {
                source: BoxedError::new(MockError::new(DbStatus::PermissionDenied)),
                location: snafu::Location::default(),
            },
            StatusCode::FORBIDDEN,
            Code::PermissionDenied,
        ),
    ] {
        let message = err.output_msg();
        let retry = err.retry_hint().as_str();
        let response = OtlpError(err).into_response();
        assert_eq!(
            retry,
            response.headers()[GREPTIME_DB_HEADER_ERROR_RETRY_HINT]
        );
        assert_eq!(message, decode_status(response, status, code).await);
    }
}

#[tokio::test]
async fn metrics_route_can_be_mounted_independently() {
    let app = Router::new()
        .route("/metrics", metrics_route())
        .with_state(OtlpState {
            handler: Arc::new(UnreachableHandler),
            with_metric_engine: true,
        })
        .layer(Extension(QueryContext::arc().fork()));
    let request = Request::post("/metrics")
        .body(Body::from(vec![0xff]))
        .unwrap();
    let response = app.oneshot(request).await.unwrap();
    let message = decode_status(
        response,
        StatusCode::BAD_REQUEST,
        tonic::Code::InvalidArgument,
    )
    .await;
    assert!(
        message.contains("Failed to decode OTLP request"),
        "{message}"
    );
}

#[tokio::test]
async fn otlp_route_encodes_extractor_and_decode_errors() {
    let app = crate::http::HttpServer::route_otlp::<()>(
        Arc::new(UnreachableHandler),
        true,
        ServerMemoryLimiter::default(),
    )
    .layer(Extension(QueryContext::arc().fork()));
    let header = "x-greptime-otlp-metric-translation-strategy";
    for (request, expected) in [
        (
            Request::post("/v1/metrics")
                .header(header, "invalid")
                .body(Body::empty())
                .unwrap(),
            header,
        ),
        (
            Request::post("/v1/metrics")
                .body(Body::from(vec![0xff]))
                .unwrap(),
            "Failed to decode OTLP request",
        ),
    ] {
        let response = app.clone().oneshot(request).await.unwrap();
        let message = decode_status(
            response,
            StatusCode::BAD_REQUEST,
            tonic::Code::InvalidArgument,
        )
        .await;
        assert!(message.contains(expected), "{message}");
    }
}

#[tokio::test]
async fn otlp_path_middleware_preserves_headers_and_other_responses() {
    let path = "/v1/otlp/v1/metrics";
    for (uri, status, body, expected) in [
        (
            path,
            StatusCode::TOO_MANY_REQUESTS,
            r#"{"error":"slow down"}"#,
            Some((tonic::Code::ResourceExhausted, "slow down")),
        ),
        (
            path,
            StatusCode::UNAUTHORIZED,
            "missing credentials",
            Some((tonic::Code::Unauthenticated, "missing credentials")),
        ),
        (
            path,
            StatusCode::SERVICE_UNAVAILABLE,
            r#"{"error":"region migrating"}"#,
            Some((tonic::Code::Unavailable, "region migrating")),
        ),
        (
            path,
            StatusCode::GATEWAY_TIMEOUT,
            "",
            Some((tonic::Code::DeadlineExceeded, "Gateway Timeout")),
        ),
        (path, StatusCode::OK, "success", None),
        (
            "/v1/sql",
            StatusCode::BAD_REQUEST,
            r#"{"error":"invalid SQL"}"#,
            None,
        ),
    ] {
        let app = Router::new()
            .fallback(move || async move {
                (
                    status,
                    [
                        ("content-length", body.len().to_string().as_str()),
                        ("retry-after", "5"),
                        (GREPTIME_DB_HEADER_ERROR_RETRY_HINT, "retryable"),
                    ],
                    body,
                )
                    .into_response()
            })
            .layer(middleware::from_fn(otlp_path_error_response_middleware));
        let response = app
            .oneshot(Request::post(uri).body(Body::empty()).unwrap())
            .await
            .unwrap();
        assert_eq!(response.headers()[header::RETRY_AFTER], "5");
        assert_eq!(
            response.headers()[GREPTIME_DB_HEADER_ERROR_RETRY_HINT],
            "retryable"
        );
        if let Some((code, message)) = expected {
            if let Some(length) = response.headers().get(header::CONTENT_LENGTH) {
                assert_ne!(*length, body.len().to_string());
            }
            assert_eq!(message, decode_status(response, status, code).await);
        } else {
            assert_eq!(status, response.status());
            assert_eq!(
                "text/plain; charset=utf-8",
                response.headers()[header::CONTENT_TYPE]
            );
            assert_eq!(body, to_bytes(response.into_body(), 1024).await.unwrap());
        }
    }
}

#[tokio::test]
async fn otlp_auth_rejection_through_http_server_build_is_protobuf() {
    let provider =
        auth::static_user_provider_from_option("static_user_provider:cmd:user=password").unwrap();
    let server = crate::http::HttpServerBuilder::new(Default::default())
        .with_otlp_handler(Arc::new(UnreachableHandler), true)
        .with_user_provider(Arc::new(provider))
        .build();
    let app = server.build(server.make_app()).unwrap();

    let response = app
        .oneshot(
            Request::post("/v1/otlp/v1/metrics")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    let message = decode_status(
        response,
        StatusCode::UNAUTHORIZED,
        tonic::Code::Unauthenticated,
    )
    .await;
    assert!(!message.is_empty());
}
