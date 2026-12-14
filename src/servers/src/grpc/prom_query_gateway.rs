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

//! PrometheusGateway provides a gRPC interface to query Prometheus metrics
//! by PromQL. The behavior is similar to the Prometheus HTTP API.

use std::sync::Arc;

use api::v1::prometheus_gateway_server::PrometheusGateway;
use api::v1::promql_request::Promql;
use api::v1::{PromqlRequest, PromqlResponse, ResponseHeader};
use async_trait::async_trait;
use auth::UserProviderRef;
use common_error::ext::ErrorExt;
use common_error::status_code::StatusCode;
use common_query::promql_annotations::promql_annotation_collector;
use common_time::util::current_time_rfc3339;
use promql_parser::parser::value::ValueType;
use query::parser::PromQuery;
use session::context::{Channel, QueryContext};
use snafu::OptionExt;
use tonic::{Request, Response};

use crate::error::InvalidQuerySnafu;
use crate::grpc::TonicResult;
use crate::grpc::context_auth::auth;
use crate::grpc::greptime_handler::create_query_context;
use crate::http::prometheus::{PrometheusJsonResponse, retrieve_metric_name_and_result_type};
use crate::prometheus_handler::{ParsedPromQuery, PrometheusHandlerRef};

pub struct PrometheusGatewayService {
    handler: PrometheusHandlerRef,
    user_provider: Option<UserProviderRef>,
}

#[async_trait]
impl PrometheusGateway for PrometheusGatewayService {
    async fn handle(&self, req: Request<PromqlRequest>) -> TonicResult<Response<PromqlResponse>> {
        let mut is_range_query = false;
        let channel = req
            .extensions()
            .get::<Channel>()
            .copied()
            .unwrap_or(Channel::Promql);
        let inner = req.into_inner();
        let prom_query = match inner.promql.context(InvalidQuerySnafu {
            reason: "Expecting non-empty PromqlRequest.",
        })? {
            Promql::RangeQuery(range_query) => {
                is_range_query = true;
                PromQuery {
                    query: range_query.query,
                    start: range_query.start,
                    end: range_query.end,
                    step: range_query.step,
                    lookback: range_query.lookback,
                    alias: None,
                }
            }
            Promql::InstantQuery(instant_query) => {
                let time = if instant_query.time.is_empty() {
                    current_time_rfc3339()
                } else {
                    instant_query.time
                };
                PromQuery {
                    query: instant_query.query,
                    start: time.clone(),
                    end: time,
                    step: String::from("1s"),
                    lookback: instant_query.lookback,
                    alias: None,
                }
            }
        };

        let header = inner.header.as_ref();
        let query_ctx =
            create_query_context(channel, header, Default::default(), Default::default())?;

        let user_info = auth(self.user_provider.clone(), header, &query_ctx).await?;
        query_ctx.set_current_user(user_info);

        let json_response = self
            .handle_inner(prom_query, query_ctx, is_range_query)
            .await;
        let json_bytes = serde_json::to_string(&json_response).unwrap().into_bytes();

        let response = Response::new(PromqlResponse {
            header: Some(ResponseHeader {
                status: Some(api::v1::Status {
                    status_code: StatusCode::Success as _,
                    ..Default::default()
                }),
            }),
            body: json_bytes,
        });
        Ok(response)
    }
}

impl PrometheusGatewayService {
    pub fn new(handler: PrometheusHandlerRef, user_provider: Option<UserProviderRef>) -> Self {
        Self {
            handler,
            user_provider,
        }
    }

    async fn handle_inner(
        &self,
        query: PromQuery,
        ctx: Arc<QueryContext>,
        is_range_query: bool,
    ) -> PrometheusJsonResponse {
        let db = ctx.get_db_string();
        let _timer = crate::metrics::METRIC_SERVER_GRPC_PROM_REQUEST_TIMER
            .with_label_values(&[db.as_str()])
            .start_timer();

        let query = match ParsedPromQuery::parse(query, &ctx) {
            Ok(query) => query,
            Err(err) => {
                return PrometheusJsonResponse::error(err.status_code(), err.output_msg());
            }
        };
        let (metric_name, value_type) = retrieve_metric_name_and_result_type(query.expr());
        // A scalar expression is answered as one series without labels, so a metric named inside
        // the expression is not a label of that series.
        let metric_name = match value_type {
            ValueType::Scalar => None,
            _ => metric_name,
        };
        // Create the collector here so one strong reference spans planning, execution and the response;
        // the planner and executor find it by query id through the registry.
        let collector = ctx.remote_query_id().map(promql_annotation_collector);
        // A range query only returns a matrix, and matrix serialization sorts
        // samples and series, so execution order never reaches the response.
        let (query, result_type) = if is_range_query {
            (query.with_unordered_output(), ValueType::Matrix)
        } else {
            (query, value_type)
        };
        let result = self.handler.do_query_parsed(query, ctx).await;

        PrometheusJsonResponse::from_query_result(result, metric_name, result_type, collector).await
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use common_catalog::consts::{DEFAULT_CATALOG_NAME, DEFAULT_SCHEMA_NAME};

    use super::*;
    use crate::http::prometheus::tests::TestPrometheusHandler;

    async fn response_of(query: &str, is_range_query: bool) -> PrometheusJsonResponse {
        let handler = Arc::new(TestPrometheusHandler::with_samples(Arc::new(|_| {
            vec![(0, 1e12)]
        })));
        let service = PrometheusGatewayService::new(handler, None);
        let response = service
            .handle_inner(
                PromQuery {
                    query: query.to_string(),
                    start: "0".to_string(),
                    end: "1".to_string(),
                    step: "1s".to_string(),
                    ..Default::default()
                },
                Arc::new(QueryContext::with(
                    DEFAULT_CATALOG_NAME,
                    DEFAULT_SCHEMA_NAME,
                )),
                is_range_query,
            )
            .await;
        assert_eq!(None, response.status_code, "{query}: {:?}", response.error);
        response
    }

    #[tokio::test]
    async fn range_query_reports_a_scalar_expression_as_one_unlabeled_series() {
        let response = response_of("scalar(bottomk(1, demo_disk_total_bytes))", true).await;

        let json = serde_json::to_value(&response).unwrap();
        assert_eq!("matrix", json["data"]["resultType"]);
        let series = json["data"]["result"].as_array().unwrap();
        assert_eq!(1, series.len(), "{series:?}");
        assert_eq!(serde_json::json!({}), series[0]["metric"]);
    }

    #[tokio::test]
    async fn range_query_keeps_the_metric_name_of_a_vector() {
        let response = response_of("bottomk(1, demo_disk_total_bytes)", true).await;

        let json = serde_json::to_value(&response).unwrap();
        assert_eq!("matrix", json["data"]["resultType"]);
        assert_eq!(
            serde_json::json!({"__name__": "demo_disk_total_bytes"}),
            json["data"]["result"][0]["metric"]
        );
    }

    #[tokio::test]
    async fn instant_query_keeps_reporting_a_scalar() {
        let response = response_of("scalar(bottomk(1, demo_disk_total_bytes))", false).await;

        let json = serde_json::to_value(&response).unwrap();
        assert_eq!("scalar", json["data"]["resultType"]);
        let result = json["data"]["result"].as_array().unwrap();
        assert_eq!(0.0, result[0].as_f64().unwrap());
        assert_eq!(1e12, result[1].as_str().unwrap().parse::<f64>().unwrap());
    }
}
