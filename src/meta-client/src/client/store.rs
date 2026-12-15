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

use std::collections::HashSet;
use std::sync::Arc;

use api::v1::meta::store_client::StoreClient;
use api::v1::meta::{
    BatchDeleteRequest, BatchDeleteResponse, BatchGetRequest, BatchGetResponse, BatchPutRequest,
    BatchPutResponse, CompareAndPutRequest, CompareAndPutResponse, DeleteRangeRequest,
    DeleteRangeResponse, PutRequest, PutResponse, RangeRequest, RangeResponse, Role,
};
use common_grpc::channel_manager::ChannelManager;
use common_telemetry::tracing_context::TracingContext;
use snafu::{OptionExt, ResultExt, ensure};
use tokio::sync::RwLock;
use tonic::transport::Channel;

use crate::client::{Id, load_balance as lb};
use crate::error;
use crate::error::Result;

#[derive(Clone, Debug)]
pub struct Client {
    inner: Arc<RwLock<Inner>>,
}

impl Client {
    pub fn new(id: Id, role: Role, channel_manager: ChannelManager) -> Self {
        Self::new_with_read_only(id, role, channel_manager, true)
    }

    /// Builds a writable direct Store RPC client for tests.
    #[cfg(test)]
    pub(super) fn new_writable(id: Id, role: Role, channel_manager: ChannelManager) -> Self {
        Self::new_with_read_only(id, role, channel_manager, false)
    }

    fn new_with_read_only(
        id: Id,
        role: Role,
        channel_manager: ChannelManager,
        read_only: bool,
    ) -> Self {
        let inner = Arc::new(RwLock::new(Inner {
            id,
            role,
            channel_manager,
            peers: vec![],
            read_only,
        }));

        Self { inner }
    }

    pub async fn start<U, A>(&mut self, urls: A) -> Result<()>
    where
        U: AsRef<str>,
        A: AsRef<[U]>,
    {
        let mut inner = self.inner.write().await;
        inner.start(urls).await
    }

    pub async fn range(&self, req: RangeRequest) -> Result<RangeResponse> {
        let inner = self.inner.read().await;
        inner.range(req).await
    }

    pub async fn put(&self, req: PutRequest) -> Result<PutResponse> {
        let inner = self.inner.read().await;
        inner.put(req).await
    }

    pub async fn batch_get(&self, req: BatchGetRequest) -> Result<BatchGetResponse> {
        let inner = self.inner.read().await;
        inner.batch_get(req).await
    }

    pub async fn batch_put(&self, req: BatchPutRequest) -> Result<BatchPutResponse> {
        let inner = self.inner.read().await;
        inner.batch_put(req).await
    }

    pub async fn batch_delete(&self, req: BatchDeleteRequest) -> Result<BatchDeleteResponse> {
        let inner = self.inner.read().await;
        inner.batch_delete(req).await
    }

    pub async fn compare_and_put(
        &self,
        req: CompareAndPutRequest,
    ) -> Result<CompareAndPutResponse> {
        let inner = self.inner.read().await;
        inner.compare_and_put(req).await
    }

    pub async fn delete_range(&self, req: DeleteRangeRequest) -> Result<DeleteRangeResponse> {
        let inner = self.inner.read().await;
        inner.delete_range(req).await
    }
}

#[derive(Debug)]
struct Inner {
    id: Id,
    role: Role,
    channel_manager: ChannelManager,
    peers: Vec<String>,
    read_only: bool,
}

impl Inner {
    async fn start<U, A>(&mut self, urls: A) -> Result<()>
    where
        U: AsRef<str>,
        A: AsRef<[U]>,
    {
        ensure!(
            !self.is_started(),
            error::IllegalGrpcClientStateSnafu {
                err_msg: "Store client already started",
            }
        );

        self.peers = urls
            .as_ref()
            .iter()
            .map(|url| url.as_ref().to_string())
            .collect::<HashSet<_>>()
            .drain()
            .collect::<Vec<_>>();

        Ok(())
    }

    async fn range(&self, mut req: RangeRequest) -> Result<RangeResponse> {
        req.set_header(
            self.id,
            self.role,
            TracingContext::from_current_span().to_w3c(),
        );
        lb::read_from_any(&self.channel_manager, &self.peers, |channel| {
            let mut client = self.make_client(channel);
            let req = req.clone();
            async move { client.range(req).await }
        })
        .await
    }

    async fn put(&self, mut req: PutRequest) -> Result<PutResponse> {
        self.ensure_writable()?;

        let mut client = self.random_client()?;
        req.set_header(
            self.id,
            self.role,
            TracingContext::from_current_span().to_w3c(),
        );
        let res = client.put(req).await.map_err(error::Error::from)?;

        Ok(res.into_inner())
    }

    async fn batch_get(&self, mut req: BatchGetRequest) -> Result<BatchGetResponse> {
        req.set_header(
            self.id,
            self.role,
            TracingContext::from_current_span().to_w3c(),
        );
        lb::read_from_any(&self.channel_manager, &self.peers, |channel| {
            let mut client = self.make_client(channel);
            let req = req.clone();
            async move { client.batch_get(req).await }
        })
        .await
    }

    async fn batch_put(&self, mut req: BatchPutRequest) -> Result<BatchPutResponse> {
        self.ensure_writable()?;

        let mut client = self.random_client()?;
        req.set_header(
            self.id,
            self.role,
            TracingContext::from_current_span().to_w3c(),
        );
        let res = client.batch_put(req).await.map_err(error::Error::from)?;

        Ok(res.into_inner())
    }

    async fn batch_delete(&self, mut req: BatchDeleteRequest) -> Result<BatchDeleteResponse> {
        self.ensure_writable()?;

        let mut client = self.random_client()?;
        req.set_header(
            self.id,
            self.role,
            TracingContext::from_current_span().to_w3c(),
        );
        let res = client.batch_delete(req).await.map_err(error::Error::from)?;

        Ok(res.into_inner())
    }

    async fn compare_and_put(
        &self,
        mut req: CompareAndPutRequest,
    ) -> Result<CompareAndPutResponse> {
        self.ensure_writable()?;

        let mut client = self.random_client()?;
        req.set_header(
            self.id,
            self.role,
            TracingContext::from_current_span().to_w3c(),
        );
        let res = client
            .compare_and_put(req)
            .await
            .map_err(error::Error::from)?;

        Ok(res.into_inner())
    }

    async fn delete_range(&self, mut req: DeleteRangeRequest) -> Result<DeleteRangeResponse> {
        self.ensure_writable()?;

        let mut client = self.random_client()?;
        req.set_header(
            self.id,
            self.role,
            TracingContext::from_current_span().to_w3c(),
        );
        let res = client.delete_range(req).await.map_err(error::Error::from)?;

        Ok(res.into_inner())
    }

    fn random_client(&self) -> Result<StoreClient<Channel>> {
        let len = self.peers.len();
        let peer = lb::random_get(len, |i| Some(&self.peers[i])).context(
            error::IllegalGrpcClientStateSnafu {
                err_msg: "Empty peers, store client may not start yet",
            },
        )?;

        let channel = self
            .channel_manager
            .get(peer)
            .context(error::CreateChannelSnafu)?;
        Ok(self.make_client(channel))
    }

    fn ensure_writable(&self) -> Result<()> {
        if self.read_only {
            return error::ReadOnlyKvBackendSnafu {
                name: "MetaClient Store".to_string(),
            }
            .fail();
        }

        Ok(())
    }

    fn make_client(&self, channel: Channel) -> StoreClient<Channel> {
        common_grpc::configure_tonic_client!(StoreClient::new(channel), self.channel_manager)
    }

    #[inline]
    fn is_started(&self) -> bool {
        !self.peers.is_empty()
    }
}

#[cfg(test)]
mod test {
    use std::sync::Mutex;

    use api::v1::meta::store_server::StoreServer;
    use tokio::net::TcpListener;
    use tokio_stream::wrappers::TcpListenerStream;
    use tonic::codec::CompressionEncoding;
    use tonic::service::interceptor::InterceptedService;
    use tonic::{Request, Status};

    use super::*;

    #[tokio::test]
    async fn test_read_failover() {
        let mock = meta_srv::mocks::mock_with_memstore().await;
        for peer_count in [1, 2] {
            let attempts = Arc::new(Mutex::new(Vec::new()));
            let mut peers = Vec::new();
            for _ in 0..peer_count {
                let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
                peers.push(listener.local_addr().unwrap().to_string());
                let service = StoreServer::from_arc(mock.metasrv.clone())
                    .accept_compressed(CompressionEncoding::Zstd);
                let attempts = attempts.clone();
                let service = InterceptedService::new(service, move |req: Request<()>| {
                    let connection = (req.local_addr().unwrap(), req.remote_addr().unwrap());
                    let mut attempts = attempts.lock().unwrap();
                    attempts.push(connection);
                    // A VIP can keep forwarding every stream on the first connection
                    // to an unavailable backend, even while HTTP/2 stays healthy.
                    if connection == attempts[0]
                        || (peer_count > 1 && connection.0 == attempts[0].0)
                    {
                        return Err(Status::unavailable("backend offline"));
                    }
                    Ok(req)
                });
                tokio::spawn(async move {
                    tonic::transport::Server::builder()
                        .add_service(service)
                        .serve_with_incoming(TcpListenerStream::new(listener))
                        .await
                        .unwrap();
                });
            }

            let mut client = Client::new(0, Role::Frontend, ChannelManager::default());
            client.start(&peers).await.unwrap();
            if peer_count == 1 {
                client
                    .range(RangeRequest {
                        key: b"key".to_vec(),
                        ..Default::default()
                    })
                    .await
                    .unwrap();
            }
            client
                .batch_get(BatchGetRequest {
                    keys: vec![b"key".to_vec()],
                    ..Default::default()
                })
                .await
                .unwrap();
            let attempts = attempts.lock().unwrap();
            if peer_count == 1 {
                assert_eq!(3, attempts.len());
                assert_ne!(attempts[0].1, attempts[1].1);
                assert_eq!(attempts[1], attempts[2]);
            } else {
                assert_eq!(2, attempts.len());
                assert_ne!(attempts[0].0, attempts[1].0);
            }
        }
    }

    #[tokio::test]
    async fn test_already_start() {
        let mut client = Client::new(0, Role::Frontend, ChannelManager::default());
        client
            .start(&["127.0.0.1:1000", "127.0.0.1:1001"])
            .await
            .unwrap();
        let res = client.start(&["127.0.0.1:1002"]).await;
        assert!(res.is_err());
        assert!(matches!(
            res.err(),
            Some(error::Error::IllegalGrpcClientState { .. })
        ));
    }

    #[tokio::test]
    async fn test_start_with_duplicate_peers() {
        let mut client = Client::new(0, Role::Frontend, ChannelManager::default());
        client
            .start(&["127.0.0.1:1000", "127.0.0.1:1000", "127.0.0.1:1000"])
            .await
            .unwrap();
        assert_eq!(1, client.inner.write().await.peers.len());
    }

    #[tokio::test]
    async fn test_read_only_store_rejects_writes_before_rpc() {
        let client = Client::new(0, Role::Frontend, ChannelManager::default());

        fn assert_read_only<T>(result: Result<T>) {
            assert!(matches!(
                result,
                Err(error::Error::ReadOnlyKvBackend { .. })
            ));
        }

        assert_read_only(client.put(PutRequest::default()).await);
        assert_read_only(client.batch_put(BatchPutRequest::default()).await);
        assert_read_only(client.batch_delete(BatchDeleteRequest::default()).await);
        assert_read_only(
            client
                .compare_and_put(CompareAndPutRequest::default())
                .await,
        );
        assert_read_only(client.delete_range(DeleteRangeRequest::default()).await);
    }
}
