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

use api::v1::region::region_server::Region as RegionServer;
use api::v1::region::{RegionRequest, RegionResponse, region_request};
use async_trait::async_trait;
use common_runtime::Runtime;
use common_runtime::runtime::RuntimeTrait;
use common_telemetry::tracing::info_span;
use common_telemetry::tracing_context::{FutureExt, TracingContext};
use common_telemetry::warn;
use snafu::{OptionExt, ResultExt};
use tokio_util::task::AbortOnDropHandle;
use tonic::{Request, Response, Status};

use crate::error::{InvalidQuerySnafu, JoinTaskSnafu, Result};
use crate::grpc::{TonicResult, cancellation};

#[async_trait]
pub trait RegionServerHandler: Send + Sync {
    async fn handle(&self, request: region_request::Body) -> Result<RegionResponse>;

    async fn handle_region_request(&self, request: RegionRequest) -> Result<RegionResponse> {
        let body = request.body.context(InvalidQuerySnafu {
            reason: "Expecting non-empty region request body.",
        })?;
        self.handle(body).await
    }
}

pub type RegionServerHandlerRef = Arc<dyn RegionServerHandler>;

#[derive(Clone)]
pub struct RegionServerRequestHandler {
    handler: Arc<dyn RegionServerHandler>,
    runtime: Runtime,
}

impl RegionServerRequestHandler {
    pub fn new(handler: Arc<dyn RegionServerHandler>, runtime: Runtime) -> Self {
        Self { handler, runtime }
    }

    async fn handle(&self, request: RegionRequest) -> Result<RegionResponse> {
        let tracing_context = TracingContext::from_w3c(
            &request
                .header
                .as_ref()
                .context(InvalidQuerySnafu {
                    reason: "Expecting non-empty region request header.",
                })?
                .tracing_context,
        );
        let handler = self.handler.clone();

        let cancel_on_drop = matches!(request.body, Some(region_request::Body::SketchQuery(_)));

        // Keep region work off the gRPC runtime and propagate task panics.
        // The gRPC response path logs the errors it receives during `tonic::Status`
        // conversion. Standalone calls `RegionServerHandler` directly.
        let handle = self.runtime.spawn(async move {
            handler
                .handle_region_request(request)
                .trace(tracing_context.attach(info_span!("RegionServerRequestHandler::handle")))
                .await
        });

        let result = if cancel_on_drop {
            // Stop fetching sketch blobs when the caller no longer needs the result.
            AbortOnDropHandle::new(handle).await
        } else {
            // Mutations must outlive the RPC to avoid cancellation between state updates.
            // https://www.greptime.com/blogs/2023-01-12-hidden-control-flow.html
            handle.await
        };
        result.context(JoinTaskSnafu)?
    }
}

#[async_trait]
impl RegionServer for RegionServerRequestHandler {
    async fn handle(
        &self,
        request: Request<RegionRequest>,
    ) -> TonicResult<Response<RegionResponse>> {
        let remote_addr = request.remote_addr();
        let self_cloned = self.clone();
        let request_future = async move {
            let request = request.into_inner();
            let response = self_cloned.handle(request).await?;

            Ok(Response::new(response))
        };

        let cancellation_future = async move {
            warn!("Region request from {:?} cancelled by client", remote_addr);
            // If this future is executed it means the request future was dropped,
            // so it doesn't actually matter what is returned here
            Err(Status::cancelled("Region request cancelled by client"))
        };
        cancellation::with_cancellation_handler(request_future, cancellation_future).await
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Mutex;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::time::Duration;

    use api::v1::region::region_client::RegionClient;
    use api::v1::region::region_server::RegionServer as RegionService;
    use api::v1::region::{CancelCompactionRequest, RegionRequestHeader};
    use api::v1::{ResponseHeader, Status as ResponseStatus};
    use common_error::status_code::StatusCode;
    use tokio::net::TcpListener;
    use tokio::sync::Notify;
    use tokio_stream::wrappers::TcpListenerStream;
    use tokio_util::sync::CancellationToken;

    use super::*;

    #[derive(Default)]
    struct RecordingHandler {
        requests: Mutex<Vec<region_request::Body>>,
    }

    #[async_trait]
    impl RegionServerHandler for RecordingHandler {
        async fn handle(&self, request: region_request::Body) -> Result<RegionResponse> {
            self.requests.lock().unwrap().push(request);
            Ok(RegionResponse {
                header: Some(ResponseHeader {
                    status: Some(ResponseStatus {
                        status_code: StatusCode::Success as u32,
                        ..Default::default()
                    }),
                }),
                affected_rows: 1,
                ..Default::default()
            })
        }
    }

    #[derive(Default)]
    struct BlockingHandler {
        started: Notify,
        resume: Notify,
        finished: CancellationToken,
        completed: AtomicBool,
    }

    #[async_trait]
    impl RegionServerHandler for BlockingHandler {
        async fn handle(&self, _: region_request::Body) -> Result<RegionResponse> {
            let _guard = self.finished.clone().drop_guard();
            self.started.notify_one();
            self.resume.notified().await;
            self.completed.store(true, Ordering::SeqCst);
            Ok(RegionResponse::default())
        }
    }

    #[tokio::test]
    async fn test_dropping_region_request_cancels_sketch_but_preserves_writes() {
        use region_request::Body;

        for (body, is_write) in [
            (Body::SketchQuery(Default::default()), false),
            (Body::Inserts(Default::default()), true),
        ] {
            let handler = Arc::new(BlockingHandler::default());
            let bridge =
                RegionServerRequestHandler::new(handler.clone(), common_runtime::global_runtime());
            tokio::time::timeout(Duration::from_secs(5), async {
                let mut request = Box::pin(bridge.handle(RegionRequest {
                    header: Some(RegionRequestHeader::default()),
                    body: Some(body),
                }));
                tokio::select! {
                    _ = handler.started.notified() => {}
                    _ = &mut request => panic!("handler should be blocked"),
                }
                drop(request);
                if is_write {
                    handler.resume.notify_one();
                }
                handler.finished.cancelled().await;
                assert_eq!(handler.completed.load(Ordering::SeqCst), is_write);
            })
            .await
            .expect("region task did not exit");
        }
    }

    #[tokio::test]
    async fn test_cancel_compaction_forwards_through_region_handler() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let handler = Arc::new(RecordingHandler::default());
        let bridge =
            RegionServerRequestHandler::new(handler.clone(), common_runtime::global_runtime());
        let (shutdown, stopped) = tokio::sync::oneshot::channel();
        let server = tokio::spawn(async move {
            tonic::transport::Server::builder()
                .add_service(RegionService::new(bridge))
                .serve_with_incoming_shutdown(TcpListenerStream::new(listener), async {
                    let _ = stopped.await;
                })
                .await
                .unwrap();
        });
        tokio::time::timeout(Duration::from_secs(10), async {
            let mut client = RegionClient::connect(format!("http://{addr}"))
                .await
                .unwrap();
            let error = client
                .handle(RegionRequest {
                    header: None,
                    body: Some(region_request::Body::CancelCompaction(
                        CancelCompactionRequest {
                            region_id: 42,
                            task_id: "cycle-id".into(),
                        },
                    )),
                })
                .await
                .unwrap_err();
            assert_eq!(error.code(), tonic::Code::InvalidArgument);
            assert!(handler.requests.lock().unwrap().is_empty());

            let request = RegionRequest {
                header: Some(RegionRequestHeader {
                    dbname: "greptime-public".into(),
                    tracing_context: TracingContext::from_current_span().to_w3c(),
                    ..Default::default()
                }),
                body: Some(region_request::Body::CancelCompaction(
                    CancelCompactionRequest {
                        region_id: 42,
                        task_id: "cycle-id".into(),
                    },
                )),
            };
            let response = client.handle(request.clone()).await.unwrap().into_inner();
            assert_eq!(response.affected_rows, 1);
            assert_eq!(
                response.header.unwrap().status.unwrap().status_code,
                StatusCode::Success as u32
            );
            assert_eq!(
                *handler.requests.lock().unwrap(),
                vec![request.body.unwrap()]
            );
        })
        .await
        .expect("cancellation RPC did not complete");
        shutdown.send(()).unwrap();
        tokio::time::timeout(Duration::from_secs(10), server)
            .await
            .unwrap()
            .unwrap();
    }
}
