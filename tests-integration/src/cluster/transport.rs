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

use std::collections::HashMap;
use std::future::Future;
use std::ops::{Deref, DerefMut};
use std::pin::Pin;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll};

use api::v1::health_check_server::HealthCheckServer;
use api::v1::region::region_server::RegionServer;
use arrow_flight::flight_service_server::FlightServiceServer;
use client::Client;
use client::client_manager::NodeClients;
use common_grpc::channel_manager::ChannelManager;
use common_meta::DatanodeId;
use common_meta::peer::Peer;
use common_runtime::Builder as RuntimeBuilder;
use common_runtime::runtime::BuilderBuild;
use datanode::config::DatanodeOptions;
use datanode::datanode::Datanode;
use hyper_util::rt::TokioIo;
use servers::grpc::HealthCheckHandler;
use servers::grpc::flight::FlightCraftWrapper;
use servers::grpc::region_server::RegionServerRequestHandler;
use tokio::io::{AsyncRead, AsyncWrite};
use tokio::sync::Notify;
use tonic::codec::CompressionEncoding;
use tonic::transport::Server;
use tonic::transport::server::Connected;
use tower::{Layer, Service, service_fn};

use crate::test_util;

/// Flight `DoGet` and `GetFlightInfo` requests sent to a datanode over its network address (see
/// [`crate::cluster::GreptimeDbClusterBuilder::with_real_datanode_grpc_addr`]). In-process duplex requests are not
/// counted. Request totals are per datanode; active and peak counts are shared by all datanode
/// listeners in the cluster. By default, the frontend uses duplex, but it can opt into TCP with
/// [`crate::cluster::GreptimeDbClusterBuilder::with_frontend_real_datanode_grpc`].
#[derive(Debug, Default)]
pub struct DatanodeRpcStats {
    do_get_requests: AtomicUsize,
    flight_info_requests: AtomicUsize,
    active: Arc<Mutex<ActiveDoGet>>,
}

type DoGetHold = (Arc<Notify>, Arc<Notify>);

#[derive(Debug, Default)]
pub(crate) struct ActiveDoGet {
    current: usize,
    peak: usize,
    hold_next: Option<DoGetHold>,
}

impl ActiveDoGet {
    pub(crate) fn current(&self) -> usize {
        self.current
    }

    pub(crate) fn peak(&self) -> usize {
        self.peak
    }

    pub(crate) fn reset_peak(&mut self) {
        self.peak = self.current;
    }
}

impl DatanodeRpcStats {
    pub(crate) fn with_active(active: Arc<Mutex<ActiveDoGet>>) -> Self {
        Self {
            active,
            ..Default::default()
        }
    }

    /// The total number of Flight `DoGet` requests received over TCP.
    pub fn requests(&self) -> usize {
        self.do_get_requests.load(Ordering::Relaxed)
    }

    /// The total number of Flight `GetFlightInfo` requests received over TCP.
    pub fn flight_info_requests(&self) -> usize {
        self.flight_info_requests.load(Ordering::Relaxed)
    }

    /// The cluster-wide number of TCP `DoGet` calls with a pending response or live response body.
    pub fn active(&self) -> usize {
        self.active.lock().unwrap().current()
    }

    /// The cluster-wide peak number of concurrently active TCP `DoGet` calls since the last reset.
    pub fn peak_active(&self) -> usize {
        self.active.lock().unwrap().peak()
    }

    /// Reset the peak to the number of currently active calls.
    pub fn reset_peak_active(&self) {
        self.active.lock().unwrap().reset_peak();
    }

    /// Pauses the next cluster-wide Flight `DoGet` request after it reaches a datanode.
    /// The returned notifies signal when the request entered and release it to proceed.
    pub fn hold_next_do_get(&self) -> (Arc<Notify>, Arc<Notify>) {
        let entered = Arc::new(Notify::new());
        let release = Arc::new(Notify::new());
        self.active.lock().unwrap().hold_next = Some((entered.clone(), release.clone()));
        (entered, release)
    }

    fn start(self: &Arc<Self>) -> (DoGetGuard, Option<DoGetHold>) {
        self.do_get_requests.fetch_add(1, Ordering::Relaxed);
        let mut active = self.active.lock().unwrap();
        active.current += 1;
        active.peak = active.peak.max(active.current);
        let hold = active.hold_next.take();
        (DoGetGuard(self.clone()), hold)
    }
}

/// Keeps a `DoGet` active until its response body is dropped, including cancellation and errors.
struct DoGetGuard(Arc<DatanodeRpcStats>);

impl Drop for DoGetGuard {
    fn drop(&mut self) {
        self.0.active.lock().unwrap().current -= 1;
    }
}

pub(crate) async fn build_datanode_clients(
    clients: Arc<NodeClients>,
    instances: &HashMap<DatanodeId, Datanode>,
    options: &[DatanodeOptions],
    rpc_stats: &HashMap<DatanodeId, Arc<DatanodeRpcStats>>,
) {
    for opts in options {
        let datanode_id = opts.node_id.unwrap();
        let instance = &instances[&datanode_id];
        let (addr, client) = create_datanode_client(
            instance,
            &opts.grpc.server_addr,
            rpc_stats.get(&datanode_id).cloned(),
        )
        .await;
        clients
            .insert_client(Peer::new(datanode_id, addr), client)
            .await;
    }
}

/// Runs a gRPC server that serves the region server of `datanode` over `incoming` until the
/// cluster is dropped.
fn serve_datanode_region_server<I, IO>(
    datanode: &Datanode,
    incoming: I,
    rpc_stats: Option<Arc<DatanodeRpcStats>>,
) where
    I: futures::Stream<Item = Result<IO, std::io::Error>> + Send + 'static,
    IO: AsyncRead + AsyncWrite + Connected + Unpin + Send + 'static,
{
    let runtime = RuntimeBuilder::default()
        .worker_threads(2)
        .thread_name("grpc-handlers")
        .build()
        .unwrap();

    let flight_handler = FlightCraftWrapper(datanode.region_server());
    let region_server_handler =
        RegionServerRequestHandler::new(Arc::new(datanode.region_server()), runtime);

    tokio::spawn(async move {
        Server::builder()
            .layer(CountRequestsLayer { rpc_stats })
            .add_service(
                FlightServiceServer::new(flight_handler)
                    .accept_compressed(CompressionEncoding::Gzip)
                    .accept_compressed(CompressionEncoding::Zstd)
                    .send_compressed(CompressionEncoding::Gzip)
                    .send_compressed(CompressionEncoding::Zstd),
            )
            .add_service(
                RegionServer::new(region_server_handler)
                    .accept_compressed(CompressionEncoding::Gzip)
                    .accept_compressed(CompressionEncoding::Zstd)
                    .send_compressed(CompressionEncoding::Gzip)
                    .send_compressed(CompressionEncoding::Zstd),
            )
            .add_service(HealthCheckServer::new(HealthCheckHandler))
            .serve_with_incoming(incoming)
            .await
    });
}

/// Serves the region server of `datanode` and returns the address and the client of the address.
///
/// The returned client is always an in-process duplex client, keeping its traffic out of
/// `rpc_stats`. The frontend can instead use separate TCP clients when opted in.
///
/// [`test_util::PEER_PLACEHOLDER_ADDR`] is not a real address, so it cannot be served over the
/// network at all. Any other address is a real one: the region server is additionally served on
/// its local TCP port, and `rpc_stats` counts requests reaching that port.
pub(crate) async fn create_datanode_client(
    datanode: &Datanode,
    addr: &str,
    rpc_stats: Option<Arc<DatanodeRpcStats>>,
) -> (String, Client) {
    let (client, server) = tokio::io::duplex(1024);
    serve_datanode_region_server(
        datanode,
        futures::stream::iter(vec![Ok::<_, std::io::Error>(server)]),
        None,
    );

    if addr != test_util::PEER_PLACEHOLDER_ADDR {
        let listener = tokio::net::TcpListener::bind(addr).await.unwrap();
        let incoming = tokio_stream::wrappers::TcpListenerStream::new(listener);
        serve_datanode_region_server(datanode, incoming, rpc_stats);
    }

    let mut client = Some(client);
    let channel_manager = ChannelManager::new();
    channel_manager
        .reset_with_connector(
            addr,
            service_fn(move |_| {
                let client = client.take();

                async move {
                    client
                        .map(TokioIo::new)
                        .ok_or_else(|| std::io::Error::other("Client already taken"))
                }
            }),
        )
        .unwrap();

    (
        addr.to_string(),
        // The mock connector pool lives on this single manager, so both lanes
        // intentionally share it (same semantics as the legacy constructor).
        Client::with_query_and_control_managers(channel_manager.clone(), channel_manager, [addr]),
    )
}

/// Creates a client of a datanode that refuses connections.
pub(crate) fn create_offline_client(addr: &str) -> Client {
    let channel_manager = ChannelManager::new();
    channel_manager
        .reset_with_connector(
            addr,
            service_fn(|_| async {
                Err::<TokioIo<tokio::io::DuplexStream>, _>(std::io::Error::from(
                    std::io::ErrorKind::ConnectionRefused,
                ))
            }),
        )
        .unwrap();
    Client::with_query_and_control_managers(channel_manager.clone(), channel_manager, [addr])
}

/// Counts Flight planning and read requests received by the wrapped server.
#[derive(Clone)]
struct CountRequests<S> {
    inner: S,
    rpc_stats: Option<Arc<DatanodeRpcStats>>,
}

impl<S, ReqBody> Service<http::Request<ReqBody>> for CountRequests<S>
where
    S: Service<http::Request<ReqBody>, Response = http::Response<tonic::body::Body>>,
    S::Future: Send + 'static,
    S::Error: Send + 'static,
{
    type Response = http::Response<tonic::body::Body>;
    type Error = S::Error;
    type Future = Pin<Box<dyn Future<Output = Result<Self::Response, Self::Error>> + Send>>;

    fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        self.inner.poll_ready(cx)
    }

    fn call(&mut self, request: http::Request<ReqBody>) -> Self::Future {
        let started = self
            .rpc_stats
            .as_ref()
            .and_then(|stats| match request.uri().path() {
                "/arrow.flight.protocol.FlightService/DoGet" => Some(stats.start()),
                "/arrow.flight.protocol.FlightService/GetFlightInfo" => {
                    stats.flight_info_requests.fetch_add(1, Ordering::Relaxed);
                    None
                }
                _ => None,
            });
        let (guard, hold) = match started {
            Some((guard, hold)) => (Some(guard), hold),
            None => (None, None),
        };
        let future = self.inner.call(request);

        Box::pin(async move {
            if let Some((entered, release)) = hold {
                entered.notify_one();
                release.notified().await;
            }
            let response = future.await?;
            Ok(response.map(|body| match guard {
                Some(guard) => {
                    // The pinned body delegates HTTP frames (including gRPC trailers) while the
                    // pointer owns the guard until the body is dropped.
                    tonic::body::Body::new(Pin::new(GuardedBody {
                        body: Box::new(body),
                        _guard: guard,
                    }))
                }
                None => body,
            }))
        })
    }
}

// Dereferencing to the inner body lets tonic wrap it while keeping the guard alive until the
// streaming body is completed and dropped, or the caller cancels the response.
struct GuardedBody {
    body: Box<tonic::body::Body>,
    _guard: DoGetGuard,
}

impl Deref for GuardedBody {
    type Target = tonic::body::Body;

    fn deref(&self) -> &Self::Target {
        &self.body
    }
}

impl DerefMut for GuardedBody {
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut self.body
    }
}

#[derive(Clone)]
struct CountRequestsLayer {
    rpc_stats: Option<Arc<DatanodeRpcStats>>,
}

impl<S> Layer<S> for CountRequestsLayer {
    type Service = CountRequests<S>;

    fn layer(&self, inner: S) -> Self::Service {
        CountRequests {
            inner,
            rpc_stats: self.rpc_stats.clone(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn test_do_get_stats_follow_response_body_lifetime() {
        let stats = Arc::new(DatanodeRpcStats::default());
        let mut service = CountRequests {
            inner: service_fn(|_: http::Request<()>| async {
                let stream = futures::stream::once(async {
                    Ok::<_, std::io::Error>(axum::body::Bytes::from_static(b"data"))
                });
                let body = tonic::body::Body::new(axum::body::Body::from_stream(stream));
                Ok::<_, std::convert::Infallible>(http::Response::new(body))
            }),
            rpc_stats: Some(stats.clone()),
        };
        let request = || {
            http::Request::builder()
                .uri("/arrow.flight.protocol.FlightService/DoGet")
                .body(())
                .unwrap()
        };

        let first = service.call(request()).await.unwrap();
        let other_stats = Arc::new(DatanodeRpcStats {
            active: stats.active.clone(),
            ..Default::default()
        });
        service.rpc_stats = Some(other_stats.clone());
        let second = service.call(request()).await.unwrap();
        assert_eq!(
            (
                stats.requests(),
                other_stats.requests(),
                stats.active(),
                stats.peak_active()
            ),
            (1, 1, 2, 2)
        );
        assert_eq!((other_stats.active(), other_stats.peak_active()), (2, 2));
        stats.reset_peak_active();
        assert_eq!(stats.peak_active(), 2);

        // Completing one body and dropping another both release their guards.
        let body = axum::body::Body::new(first.into_body());
        assert_eq!(
            axum::body::to_bytes(body, usize::MAX).await.unwrap(),
            "data"
        );
        assert_eq!(stats.active(), 1);
        stats.reset_peak_active();
        assert_eq!(stats.peak_active(), 1);
        drop(second);
        assert_eq!(stats.active(), 0);
        stats.reset_peak_active();
        assert_eq!(stats.peak_active(), 0);

        let other = http::Request::builder().uri("/other").body(()).unwrap();
        let other = service.call(other).await.unwrap();
        assert_eq!(
            (stats.requests(), other_stats.requests(), stats.active()),
            (1, 1, 0)
        );
        drop(other);
    }

    #[tokio::test]
    async fn test_do_get_stats_release_on_future_cancel_or_error() {
        let stats = Arc::new(DatanodeRpcStats::default());
        let request = || {
            http::Request::builder()
                .uri("/arrow.flight.protocol.FlightService/DoGet")
                .body(())
                .unwrap()
        };
        let mut pending = CountRequests {
            inner: service_fn(|_: http::Request<()>| {
                std::future::pending::<
                    Result<http::Response<tonic::body::Body>, std::convert::Infallible>,
                >()
            }),
            rpc_stats: Some(stats.clone()),
        };
        let future = pending.call(request());
        assert_eq!(stats.active(), 1);
        drop(future);
        assert_eq!(stats.active(), 0);

        let mut failing = CountRequests {
            inner: service_fn(|_: http::Request<()>| async {
                Err::<http::Response<tonic::body::Body>, _>(std::io::Error::other("failed"))
            }),
            rpc_stats: Some(stats.clone()),
        };
        assert!(failing.call(request()).await.is_err());
        assert_eq!(
            (stats.requests(), stats.active(), stats.peak_active()),
            (2, 0, 1)
        );
    }
}
