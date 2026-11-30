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
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use api::v1::meta::cluster_client::ClusterClient;
use api::v1::meta::cluster_server::{Cluster, ClusterServer};
use api::v1::meta::heartbeat_client::HeartbeatClient;
use api::v1::meta::heartbeat_server::HeartbeatServer;
use api::v1::meta::procedure_service_server::ProcedureService;
use api::v1::meta::{
    DdlTaskRequest, HeartbeatRequest, RangeRequest as PbRangeRequest, RequestHeader, Role,
};
use common_base::Plugins;
use common_meta::election::object_store::testing::ElectionFixture;
use common_meta::election::{Election, LeaderChangeMessage};
use common_meta::kv_backend::{KvBackend, memory::MemoryKvBackend};
use common_meta::leadership_notifier::{
    DefaultLeadershipChangeNotifierCustomizer, LeadershipChangeListener, LeadershipChangeNotifier,
    LeadershipChangeNotifierCustomizer, LeadershipChangeNotifierCustomizerRef,
};
use common_meta::rpc::store::{PutRequest, RangeRequest};
use tokio::net::TcpListener;
use tokio::sync::{Semaphore, mpsc, oneshot};
use tokio::time::timeout;
use tokio_stream::wrappers::{ReceiverStream, TcpListenerStream};
use tonic::codec::CompressionEncoding;
use tonic::service::interceptor::InterceptedService;
use tonic::transport::{Endpoint, Server};
use tonic::{Code, Request};

use super::{Metasrv, MetasrvOptions};
use crate::error::Error;
use crate::metasrv::builder::MetasrvBuilder;

#[derive(Debug, PartialEq, Eq)]
enum Callback {
    Started,
    Stopped,
    Exited,
}

struct ObserveLeadership {
    callbacks: mpsc::UnboundedSender<Callback>,
    start_permits: Arc<Semaphore>,
    extra_listeners: DefaultLeadershipChangeNotifierCustomizer,
}

impl LeadershipChangeNotifierCustomizer for ObserveLeadership {
    fn customize(&self, notifier: &mut LeadershipChangeNotifier) {
        self.extra_listeners.customize(notifier);
        notifier.add_listener(Arc::new(LeadershipObserver {
            callbacks: self.callbacks.clone(),
            start_permits: self.start_permits.clone(),
        }));
    }

    fn add_listener(&self, listener: Arc<dyn LeadershipChangeListener>) {
        self.extra_listeners.add_listener(listener);
    }
}

struct LeadershipObserver {
    callbacks: mpsc::UnboundedSender<Callback>,
    start_permits: Arc<Semaphore>,
}

#[async_trait::async_trait]
impl LeadershipChangeListener for LeadershipObserver {
    fn name(&self) -> &str {
        "object-store-election-test"
    }

    async fn on_leader_start(&self) -> common_meta::error::Result<()> {
        self.callbacks.send(Callback::Started).unwrap();
        self.start_permits.acquire().await.unwrap().forget();
        Ok(())
    }

    async fn on_leader_stop(&self) -> common_meta::error::Result<()> {
        self.callbacks.send(Callback::Stopped).unwrap();
        Ok(())
    }
}

impl Drop for LeadershipObserver {
    fn drop(&mut self) {
        let _ = self.callbacks.send(Callback::Exited);
    }
}

fn observe_leadership() -> (Plugins, mpsc::UnboundedReceiver<Callback>, Arc<Semaphore>) {
    let (callbacks, rx) = mpsc::unbounded_channel();
    let start_permits = Arc::new(Semaphore::new(0));
    let plugins = Plugins::new();
    plugins.insert(Arc::new(ObserveLeadership {
        callbacks,
        start_permits: start_permits.clone(),
        extra_listeners: Default::default(),
    }) as LeadershipChangeNotifierCustomizerRef);
    (plugins, rx, start_permits)
}

async fn wait_for_ready(metasrv: &Metasrv) {
    while !metasrv.is_leader() {
        tokio::time::sleep(Duration::from_millis(1)).await;
    }
}

async fn open_heartbeat(
    heartbeat: &mut HeartbeatClient<tonic::transport::Channel>,
    member_id: u64,
) -> (
    mpsc::Sender<HeartbeatRequest>,
    tonic::Streaming<api::v1::meta::HeartbeatResponse>,
) {
    let (tx, rx) = mpsc::channel(4);
    tx.send(HeartbeatRequest {
        header: Some(RequestHeader {
            role: Role::Flownode.into(),
            member_id,
            ..Default::default()
        }),
        ..Default::default()
    })
    .await
    .unwrap();
    let stream = heartbeat
        .heartbeat(ReceiverStream::new(rx))
        .await
        .unwrap()
        .into_inner();
    (tx, stream)
}

#[tokio::test]
async fn test_object_store_election_metasrv_admission_and_heartbeat_lifecycle() {
    timeout(Duration::from_secs(20), exercise_object_store_election())
        .await
        .expect("metasrv election scenario did not finish");
}

async fn exercise_object_store_election() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    let fixture = ElectionFixture::new().await;
    let election = fixture.election(&addr);
    let follower_election = fixture.election("follower:3002");
    let mut events = election.subscribe_leader_change();
    let (plugins, mut callbacks, start_permits) = observe_leadership();

    let mut options = MetasrvOptions {
        enable_telemetry: false,
        ..Default::default()
    };
    options.grpc.server_addr = addr.clone();
    let storage = Arc::new(MemoryKvBackend::new());
    let leader = Arc::new(
        MetasrvBuilder::new()
            .options(options)
            .kv_backend(storage.clone())
            .election(Some(election.clone()))
            .plugins(plugins)
            .build()
            .await
            .unwrap(),
    );
    let follower = MetasrvBuilder::new()
        .kv_backend(storage)
        .election(Some(follower_election.clone()))
        .build()
        .await
        .unwrap();

    let requests = Arc::new(AtomicUsize::new(0));
    let cluster = InterceptedService::new(
        ClusterServer::from_arc(leader.clone())
            .accept_compressed(CompressionEncoding::Gzip)
            .accept_compressed(CompressionEncoding::Zstd),
        {
            let requests = requests.clone();
            move |req: Request<()>| {
                requests.fetch_add(1, Ordering::Relaxed);
                Ok(req)
            }
        },
    );
    let (stop_server, shutdown) = oneshot::channel();
    let server = tokio::spawn(
        Server::builder()
            .add_service(cluster)
            .add_service(HeartbeatServer::from_arc(leader.clone()))
            .serve_with_incoming_shutdown(TcpListenerStream::new(listener), async {
                let _ = shutdown.await;
            }),
    );

    leader.try_start().await.unwrap();
    let LeaderChangeMessage::Elected(first) = events.recv().await.unwrap() else {
        panic!("expected Elected");
    };
    assert_eq!(first.revision(), 1);
    assert_eq!(callbacks.recv().await, Some(Callback::Started));
    start_permits.add_permits(1);
    wait_for_ready(&leader).await;
    assert!(leader.state.read().unwrap().enable_leader_cache());

    let channel = Endpoint::from_shared(format!("http://{addr}"))
        .unwrap()
        .connect()
        .await
        .unwrap();
    let mut heartbeat = HeartbeatClient::new(channel.clone());
    let mut cluster = ClusterClient::new(channel);
    let (heartbeat_tx, mut stream) = open_heartbeat(&mut heartbeat, 11).await;
    let first_response = stream.message().await.unwrap().unwrap();
    assert!(!first_response.is_not_leader());
    assert!(first_response.heartbeat_config.is_some());

    const KEY: &[u8] = b"test-object-store-election";
    leader
        .in_memory()
        .put(PutRequest::new().with_key(KEY).with_value(b"v1"))
        .await
        .unwrap();
    let route = || RangeRequest::new().with_key(KEY);
    fixture
        .set_wall_time_from_head(Duration::from_secs(7))
        .await;
    let response = follower.meta_peer_client().range(route()).await.unwrap();
    assert_eq!(response.kvs.len(), 1);
    let forwarded = requests.load(Ordering::Relaxed);
    assert_eq!(forwarded, 1);

    for cutoff in [8, 11] {
        fixture
            .set_wall_time_from_head(Duration::from_secs(cutoff))
            .await;
        assert!(matches!(
            follower.meta_peer_client().range(route()).await,
            Err(Error::KvBackend {
                source: common_meta::error::Error::ElectionNoLeader { .. },
                ..
            })
        ));
        assert_eq!(requests.load(Ordering::Relaxed), forwarded);
    }

    fixture
        .set_wall_time_from_head(Duration::from_secs(7))
        .await;
    election.reset_campaign().await;
    let LeaderChangeMessage::StepDown(retired) = events.recv().await.unwrap() else {
        panic!("expected StepDown");
    };
    assert!(Arc::ptr_eq(&first, &retired));
    assert_eq!(follower_election.leader().await.unwrap().0, addr);
    // The actual RPC must fence the retired term immediately.
    let response = cluster
        .range(PbRangeRequest::from(route()))
        .await
        .unwrap()
        .into_inner();
    assert!(response.header.unwrap().is_not_leader());
    let ddl = leader
        .ddl(Request::new(DdlTaskRequest::default()))
        .await
        .unwrap();
    assert!(ddl.into_inner().header.unwrap().is_not_leader());

    let status = stream.message().await.unwrap_err();
    assert_eq!(status.code(), Code::Aborted);
    assert!(status.message().contains("not leader"));
    assert!(stream.message().await.unwrap().is_none());
    drop(heartbeat_tx);

    assert_eq!(callbacks.recv().await, Some(Callback::Stopped));
    assert!(!leader.state.read().unwrap().enable_leader_cache());
    fixture
        .set_wall_time_from_head(Duration::from_secs(13))
        .await;
    let LeaderChangeMessage::Elected(second) = events.recv().await.unwrap() else {
        panic!("expected Elected");
    };
    assert_eq!(second.revision(), 2);
    assert_eq!(callbacks.recv().await, Some(Callback::Started));
    start_permits.add_permits(1);
    wait_for_ready(&leader).await;
    assert!(leader.state.read().unwrap().enable_leader_cache());
    let response = cluster
        .range(PbRangeRequest::from(route()))
        .await
        .unwrap()
        .into_inner();
    assert!(!response.header.unwrap().is_not_leader());
    assert!(
        response.kvs.is_empty(),
        "leader changes reset the in-memory cache"
    );

    leader.shutdown().await.unwrap();
    election.shutdown().await;
    follower_election.shutdown().await;
    let LeaderChangeMessage::StepDown(retired) = events.recv().await.unwrap() else {
        panic!("expected StepDown");
    };
    assert!(Arc::ptr_eq(&second, &retired));
    assert!(events.recv().await.is_err());
    assert_eq!(callbacks.recv().await, Some(Callback::Stopped));
    assert_eq!(callbacks.recv().await, Some(Callback::Exited));
    stop_server.send(()).unwrap();
    server.await.unwrap().unwrap();
}

#[tokio::test]
async fn test_object_store_election_waits_for_current_term_initialization() {
    timeout(
        Duration::from_secs(20),
        exercise_blocked_initialization(100, 2),
    )
    .await
    .expect("term initialization scenario did not finish");
}

#[tokio::test]
async fn test_object_store_election_resynchronizes_after_lag() {
    // Two StepDown/Elected pairs overflow the two-message buffer while
    // Metasrv is held inside the first term's startup callback.
    timeout(
        Duration::from_secs(20),
        exercise_blocked_initialization(2, 3),
    )
    .await
    .expect("lagged election scenario did not finish");
}

async fn exercise_blocked_initialization(event_capacity: usize, last_epoch: u64) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    let fixture = ElectionFixture::new().await;
    let election = fixture.election_with_event_capacity(&addr, event_capacity);
    let mut events = election.subscribe_leader_change();
    let (plugins, mut callbacks, start_permits) = observe_leadership();
    let mut options = MetasrvOptions {
        enable_telemetry: false,
        ..Default::default()
    };
    options.grpc.server_addr = addr.clone();
    let metasrv = Arc::new(
        MetasrvBuilder::new()
            .options(options)
            .kv_backend(Arc::new(MemoryKvBackend::new()))
            .election(Some(election.clone()))
            .plugins(plugins)
            .build()
            .await
            .unwrap(),
    );
    let (stop_server, shutdown) = oneshot::channel();
    let server = tokio::spawn(
        crate::bootstrap::router(metasrv.clone()).serve_with_incoming_shutdown(
            TcpListenerStream::new(listener),
            async {
                let _ = shutdown.await;
            },
        ),
    );
    let channel = Endpoint::from_shared(format!("http://{addr}"))
        .unwrap()
        .connect()
        .await
        .unwrap();
    let mut heartbeat = HeartbeatClient::new(channel);

    metasrv.try_start().await.unwrap();
    let LeaderChangeMessage::Elected(first) = events.recv().await.unwrap() else {
        panic!("expected Elected");
    };
    assert_eq!(first.term().unwrap().epoch, 1);
    assert_eq!(callbacks.recv().await, Some(Callback::Started));

    const KEY: &[u8] = b"previous-term";
    metasrv
        .in_memory()
        .put(PutRequest::new().with_key(KEY).with_value(b"stale"))
        .await
        .unwrap();
    let mut current = first.clone();
    for epoch in 2..=last_epoch {
        election.reset_campaign().await;
        let LeaderChangeMessage::StepDown(retired) = events.recv().await.unwrap() else {
            panic!("expected StepDown");
        };
        assert_eq!(retired.term(), current.term());
        fixture
            .set_wall_time_from_head(Duration::from_secs(13))
            .await;
        let LeaderChangeMessage::Elected(next) = events.recv().await.unwrap() else {
            panic!("expected Elected");
        };
        assert_eq!(next.term().unwrap().epoch, epoch);
        current = next;
    }
    assert_eq!(
        election.leader_term_gate().unwrap().current_term(),
        current.term()
    );
    assert!(callbacks.try_recv().is_err());
    assert!(metasrv.in_memory().get(KEY).await.unwrap().is_some());

    let range = || PbRangeRequest::from(RangeRequest::new().with_key(KEY));
    let response = metasrv
        .range(Request::new(range()))
        .await
        .unwrap()
        .into_inner();
    assert!(response.header.unwrap().is_not_leader());
    let ddl = metasrv
        .ddl(Request::new(DdlTaskRequest::default()))
        .await
        .unwrap()
        .into_inner();
    assert!(ddl.header.unwrap().is_not_leader());
    fixture
        .set_wall_time_from_head(Duration::from_secs(8))
        .await;
    assert!(matches!(
        metasrv
            .meta_peer_client()
            .range(RangeRequest::new().with_key(KEY))
            .await,
        Err(Error::KvBackend {
            source: common_meta::error::Error::ElectionNoLeader { .. },
            ..
        })
    ));

    let (tx, mut stream) = open_heartbeat(&mut heartbeat, 12).await;
    assert!(stream.message().await.unwrap().unwrap().is_not_leader());
    assert_eq!(stream.message().await.unwrap_err().code(), Code::Aborted);
    assert!(stream.message().await.unwrap().is_none());
    drop(tx);

    start_permits.add_permits(1);
    assert_eq!(callbacks.recv().await, Some(Callback::Stopped));
    assert_eq!(callbacks.recv().await, Some(Callback::Started));
    assert!(
        !metasrv.is_leader(),
        "the new term's startup callback has not completed"
    );
    assert!(metasrv.in_memory().get(KEY).await.unwrap().is_none());
    start_permits.add_permits(1);
    wait_for_ready(&metasrv).await;
    let response = metasrv
        .range(Request::new(range()))
        .await
        .unwrap()
        .into_inner();
    assert!(!response.header.unwrap().is_not_leader());
    assert!(response.kvs.is_empty());

    if last_epoch > 2 {
        // Replay the old retirement and a duplicate of the recovered term.
        fixture.replay_event(&election, LeaderChangeMessage::StepDown(first));
        fixture.replay_event(&election, LeaderChangeMessage::Elected(current));
        assert!(
            timeout(Duration::from_millis(150), callbacks.recv())
                .await
                .is_err()
        );
        assert!(metasrv.is_leader());
    }

    metasrv.shutdown().await.unwrap();
    election.shutdown().await;
    assert_eq!(callbacks.recv().await, Some(Callback::Stopped));
    assert_eq!(callbacks.recv().await, Some(Callback::Exited));
    stop_server.send(()).unwrap();
    server.await.unwrap().unwrap();
}
