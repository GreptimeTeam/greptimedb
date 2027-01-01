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

pub use servers_api::metrics::*;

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
    use session::context::{QueryContext, QueryContextRef};
    use tower::ServiceExt;

    use super::*;
    use crate::error::Result;
    use crate::http::handler::tests::TestSqlQueryHandler;
    use crate::http::{HttpOptions, HttpServerBuilder};
    use crate::influxdb::InfluxdbRequest;
    use crate::prometheus_handler::PrometheusHandler;
    use crate::query_handler::{
        ElasticsearchMetadataKind, InfluxdbLineProtocolHandler, PipelineHandler,
    };

    #[tokio::test]
    async fn test_http_metrics_deferred_schema_selection() {
        use axum::{Extension, middleware};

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

        async fn put_elasticsearch_metadata(
            &self,
            _: ElasticsearchMetadataKind,
            _: &str,
            _: &str,
            _: &str,
            _: QueryContextRef,
        ) -> Result<()> {
            unreachable!()
        }

        async fn list_elasticsearch_metadata(
            &self,
            _: ElasticsearchMetadataKind,
            _: &str,
            _: Option<&str>,
            _: QueryContextRef,
        ) -> Result<Vec<(String, String)>> {
            unreachable!()
        }

        async fn delete_elasticsearch_metadata(
            &self,
            _: ElasticsearchMetadataKind,
            _: &str,
            _: &str,
            _: QueryContextRef,
        ) -> Result<bool> {
            unreachable!()
        }
    }
}
