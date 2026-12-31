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

use api::region::RegionResponse;
use api::v1::region::{RegionRequest, RegionResponse as RegionResponseV1};
use async_trait::async_trait;
use client::region;
use common_error::ext::BoxedError;
use common_meta::error::{self as meta_error, Result as MetaResult};
use common_meta::node_manager::{
    Datanode, DatanodeManager, DatanodeRef, FlownodeManager, FlownodeRef,
};
use common_meta::peer::Peer;
use common_query::request::{BatchScanBoundsRequest, BatchScanBoundsResponse, QueryRequest};
use common_recordbatch::SendableRecordBatchStream;
use common_telemetry::tracing;
use common_telemetry::tracing_context::{FutureExt, TracingContext};
use datanode::region_server::RegionServer;
use servers_api::grpc::region_server::RegionServerHandler;
use snafu::ResultExt;

use crate::error::{InvalidRegionRequestSnafu, InvokeRegionServerSnafu, Result};

/// Routes datanode and flownode requests to the local servers.
pub struct StandaloneDatanodeManager {
    pub region_server: RegionServer,
    pub flow_server: FlownodeRef,
}

#[async_trait]
impl DatanodeManager for StandaloneDatanodeManager {
    async fn datanode(&self, _datanode: &Peer) -> DatanodeRef {
        RegionInvoker::arc(self.region_server.clone())
    }
}

#[async_trait]
impl FlownodeManager for StandaloneDatanodeManager {
    async fn flownode(&self, _node: &Peer) -> FlownodeRef {
        self.flow_server.clone()
    }
}

/// Relative to [client::region::RegionRequester]
struct RegionInvoker {
    region_server: RegionServer,
}

impl RegionInvoker {
    fn arc(region_server: RegionServer) -> Arc<Self> {
        Arc::new(Self { region_server })
    }

    async fn handle_inner(&self, request: RegionRequest) -> Result<RegionResponseV1> {
        self.region_server
            .handle_region_request(request)
            .await
            .context(InvokeRegionServerSnafu)
    }
}

#[async_trait]
impl Datanode for RegionInvoker {
    async fn handle_request(&self, request: Arc<RegionRequest>) -> MetaResult<RegionResponse> {
        // Local execution consumes the request; standalone does not retain it for retries.
        let request = Arc::try_unwrap(request)
            .map_err(|_| {
                InvalidRegionRequestSnafu {
                    reason: "local region request has multiple owners",
                }
                .build()
            })
            .map_err(BoxedError::new)
            .context(meta_error::ExternalSnafu)?;
        // The local region service already answers per-entry write results, so the
        // response is decoded with the same negotiation the remote requester uses.
        let write_entries = region::partial_write_entry_count(&request);
        let span = request
            .header
            .as_ref()
            .map(|h| TracingContext::from_w3c(&h.tracing_context))
            .unwrap_or_default()
            .attach(tracing::info_span!("RegionInvoker::handle_region_request"));
        let response = self
            .handle_inner(request)
            .trace(span)
            .await
            .map_err(BoxedError::new)
            .context(meta_error::ExternalSnafu)?;
        region::decode_region_response_for_write(response, write_entries).map_err(Into::into)
    }

    async fn handle_query(&self, request: QueryRequest) -> MetaResult<SendableRecordBatchStream> {
        let region_id = request.region_id.to_string();
        let span = request
            .header
            .as_ref()
            .map(|h| TracingContext::from_w3c(&h.tracing_context))
            .unwrap_or_default()
            .attach(tracing::info_span!(
                "RegionInvoker::handle_query",
                region_id = region_id
            ));
        self.region_server
            .handle_read(request)
            .trace(span)
            .await
            .map_err(BoxedError::new)
            .context(meta_error::ExternalSnafu)
    }

    async fn handle_scan_bounds(
        &self,
        request: BatchScanBoundsRequest,
    ) -> MetaResult<BatchScanBoundsResponse> {
        Ok(self.region_server.handle_scan_bounds(request).await)
    }
}

#[cfg(test)]
mod tests {
    use api::v1::Rows;
    use api::v1::region::{InsertRequest, InsertRequests, region_request};
    use common_error::ext::{ErrorExt, RetryHint};
    use common_error::mock::MockError;
    use common_error::status_code::StatusCode;
    use datanode::tests::{MockRegionEngine, mock_region_server};
    use mito2::engine::MITO_ENGINE_NAME;
    use mito2::test_util::CreateRequestBuilder;
    use store_api::region_request::RegionRequest as StoreRegionRequest;
    use store_api::storage::RegionId;

    use super::*;

    #[tokio::test]
    async fn test_write_preserves_original_error() {
        for (code, hint) in [
            (StatusCode::StorageUnavailable, RetryHint::Retryable),
            (StatusCode::InvalidArguments, RetryHint::NonRetryable),
        ] {
            let mut server = mock_region_server();
            let (engine, _receiver) = MockRegionEngine::with_mock_fn(
                MITO_ENGINE_NAME,
                Box::new(move |region_id, request| {
                    if matches!(request, StoreRegionRequest::Put(_)) {
                        Err(BoxedError::new(MockError::new(code).with_retry_hint(hint)))
                            .context(datanode::error::HandleRegionRequestSnafu { region_id })
                    } else {
                        Ok(0)
                    }
                }),
            );
            server.register_engine(engine);
            let mut requests = Vec::new();
            for number in 0..2 {
                let region_id = RegionId::new(1, number);
                server
                    .handle_request(
                        region_id,
                        StoreRegionRequest::Create(CreateRequestBuilder::new().build()),
                    )
                    .await
                    .unwrap();
                requests.push(InsertRequest {
                    region_id: region_id.as_u64(),
                    rows: Some(Rows::default()),
                    ..Default::default()
                });
            }
            let datanode: DatanodeRef = RegionInvoker::arc(server);
            let error = datanode
                .handle(RegionRequest {
                    header: Some(Default::default()),
                    body: Some(region_request::Body::Inserts(InsertRequests {
                        requests: requests.clone(),
                    })),
                })
                .await
                .unwrap_err();
            assert_eq!(code, error.status_code());
            assert_eq!(hint, error.retry_hint());
            assert!(!matches!(error, meta_error::Error::PartialRegion { .. }));

            // A request that did not negotiate per-entry results keeps failing as a
            // whole, even when the sibling entry was stored.
            let mut server = mock_region_server();
            let (engine, _receiver) = MockRegionEngine::with_mock_fn(
                MITO_ENGINE_NAME,
                Box::new(move |region_id, request| {
                    if matches!(request, StoreRegionRequest::Put(_))
                        && region_id.region_number() == 0
                    {
                        Err(BoxedError::new(MockError::new(code)))
                            .context(datanode::error::HandleRegionRequestSnafu { region_id })
                    } else {
                        Ok(0)
                    }
                }),
            );
            server.register_engine(engine);
            for number in 0..2 {
                server
                    .handle_request(
                        RegionId::new(1, number),
                        StoreRegionRequest::Create(CreateRequestBuilder::new().build()),
                    )
                    .await
                    .unwrap();
            }
            let datanode: DatanodeRef = RegionInvoker::arc(server);
            let error = datanode
                .handle(RegionRequest {
                    header: Some(Default::default()),
                    body: Some(region_request::Body::Inserts(InsertRequests { requests })),
                })
                .await
                .unwrap_err();
            assert_eq!(code, error.status_code());
            assert!(!matches!(error, meta_error::Error::PartialRegion { .. }));
        }
    }

    #[tokio::test]
    async fn test_write_keeps_negotiated_partial_entry_results() {
        let mut server = mock_region_server();
        let (engine, _receiver) = MockRegionEngine::with_mock_fn(
            MITO_ENGINE_NAME,
            Box::new(|region_id, request| {
                let code = StatusCode::StorageUnavailable;
                if !matches!(request, StoreRegionRequest::Put(_)) {
                    return Ok(0);
                }
                if region_id.region_number() == 0 {
                    Err(BoxedError::new(MockError::new(code)))
                        .context(datanode::error::HandleRegionRequestSnafu { region_id })
                } else {
                    Ok(2)
                }
            }),
        );
        server.register_engine(engine);
        let mut requests = Vec::new();
        for number in 0..2 {
            let region_id = RegionId::new(1, number);
            server
                .handle_request(
                    region_id,
                    StoreRegionRequest::Create(CreateRequestBuilder::new().build()),
                )
                .await
                .unwrap();
            requests.push(InsertRequest {
                region_id: region_id.as_u64(),
                rows: Some(Rows::default()),
                ..Default::default()
            });
        }
        let mut header = api::v1::region::RegionRequestHeader::default();
        api::region::set_accept_partial_result(&mut header);
        let datanode: DatanodeRef = RegionInvoker::arc(server);
        let error = datanode
            .handle(RegionRequest {
                header: Some(header),
                body: Some(region_request::Body::Inserts(InsertRequests { requests })),
            })
            .await
            .unwrap_err();
        let meta_error::Error::PartialRegion { response } = error else {
            panic!("expected a partial region error, got {error:?}");
        };
        // The stored sibling entry stays confirmed and only the failed entry is reported.
        assert_eq!(2, response.affected_rows);
        let (index, error) = response
            .failures
            .into_iter()
            .next()
            .expect("the failed entry is reported");
        assert_eq!(0, index);
        assert_eq!(StatusCode::StorageUnavailable, error.status_code());
    }
}
